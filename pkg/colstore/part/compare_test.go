package part

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// recaseRunes are the runes that the compare's tokens are made of: ASCII in
// both cases, the two runes that fold to ASCII only in some tokens, runes
// whose lowercase differs in length, titlecase digraphs, final sigma, digits
// outside ASCII and runes outside the basic plane.
var recaseRunes = []rune("aAbBiIkKsSxXzZ09İKıſßẞσςΣǅǆǄéÉȺⱥⱯɐ日𝐀𐐀𐐨١ΩωÅåϴθᎠꭰ")

// tokenSeps separate tokens: ASCII, a combining mark, U+FFFD, a soft hyphen,
// a Roman numeral, and bytes that are not UTF-8.
var tokenSeps = []string{" ", "-", "/", "\u0301", "\ufffd", "\u00ad", "\u216b", "\xff", "\xc3", "\xe2\x82"}

// recased returns a token of base re-cased rune by rune at random.
func recased(r *rand.Rand, base []rune) string {
	var b strings.Builder
	for _, c := range base {
		switch r.Intn(6) {
		case 0:
			c = unicode.ToUpper(c)
		case 1:
			c = unicode.ToLower(c)
		case 2:
			c = unicode.ToTitle(c)
		case 3:
			switch c {
			case 'i', 'I':
				c = 'İ'
			case 'k', 'K':
				c = 'K'
			}
		}
		b.WriteRune(c)
	}

	return b.String()
}

// The writer's compare of the tokens of one hash agrees with their folded
// bytes: every distinct folded word of at most 255 bytes gets a place of its
// own with unlisted false even when it shares a hash with other words or with
// an over-length word, and every word longer than 255 bytes shares an unlisted
// place for its hash, over tokens re-cased at random, in any place of the text,
// and hashes of 0 and 1 taken as one.
func TestWriterCompareAgreesWithFoldedBytes(t *testing.T) {
	t.Parallel()
	trials := 20000
	if raceDetector {
		trials = 2000
	}
	r := rand.New(rand.NewSource(101))
	for trial := range trials {
		compareTrial(t, r, trial)
	}
}

func compareTrial(t *testing.T, r *rand.Rand, trial int) {
	t.Helper()
	// A vocabulary of bases, some long, so that their tokens repeat in other
	// cases and some fold past 255 bytes; a third of the trials are of ASCII
	// words of 6 to 11 bytes, around the eight that the writer compares in
	// one load.
	bases := make([][]rune, 1+r.Intn(8))
	ascii := trial%3 == 2
	for i := range bases {
		n := 1 + r.Intn(12)
		if r.Intn(10) == 0 {
			n = 60 + r.Intn(150)
		}
		if ascii {
			n = 6 + r.Intn(6)
		}
		for range n {
			c := recaseRunes[r.Intn(len(recaseRunes))]
			if ascii {
				c = rune("aAbBzZ09"[r.Intn(8)])
			}
			bases[i] = append(bases[i], c)
		}
	}
	// Or bases that differ from the first by one rune changed, added or
	// taken away, anywhere: words of one length and head that differ.
	if trial%2 == 1 {
		root := bases[0]
		for i := 1; i < len(bases); i++ {
			b := slices.Clone(root)
			at := r.Intn(len(b))
			if ascii && r.Intn(2) == 0 {
				at = len(b) - 1
			}
			switch r.Intn(3) {
			case 0:
				b[at] = recaseRunes[r.Intn(len(recaseRunes))]
			case 1:
				b = slices.Insert(b, at, recaseRunes[r.Intn(len(recaseRunes))])
			default:
				if len(b) > 1 {
					b = slices.Delete(b, at, at+1)
				}
			}
			bases[i] = b
		}
	}
	w := NewWriter(new(bytes.Buffer), Options{})
	w.ix.collecting = true
	w.collectWords()
	set := &w.ix.wordSet
	type seenWord struct {
		word  []byte
		hash  uint64
		place uint32
	}
	byWord := map[string]*seenWord{}
	unlistedByHash := map[uint64]uint32{}
	usedPlaces := map[uint32]bool{}
	classes, many := 1+r.Intn(4), trial%10 == 0
	hashOf := map[string]uint64{}
	for range 1 + r.Intn(6) {
		var b strings.Builder
		// Values of one or two tokens put tokens at the end of the text,
		// where the writer cannot load eight bytes.
		tokens := 1 + r.Intn(20)
		if r.Intn(3) == 0 {
			tokens = 1 + r.Intn(2)
		}
		for range tokens {
			b.WriteString(recased(r, bases[r.Intn(len(bases))]))
			b.WriteString(tokenSeps[r.Intn(len(tokenSeps))])
		}
		text := []byte(b.String())
		if r.Intn(2) == 0 {
			text = bytes.TrimRight(text, " -/")
		}
		hashes, spans := tokenfilter.AppendHashesSpans(nil, nil, text)
		// Every word gets a class of its own folded bytes, of few classes,
		// so that words share hashes; with many, the set grows.
		forced := make([]uint64, len(hashes))
		for k := range hashes {
			word := string(tokenfilter.AppendFolded(nil, text[spans[2*k]:spans[2*k+1]]))
			h, ok := hashOf[word]
			if !ok {
				if many {
					h = uint64(len(hashOf))*0x9e3779b97f4a7c15 | 2
				} else {
					h = uint64(r.Intn(classes))
				}
				hashOf[word] = h
			}
			forced[k] = h
		}
		places := w.addWords(set, forced, spans, text, nil)
		for k, h := range forced {
			if h == 0 {
				h = 1
			}
			word := tokenfilter.AppendFolded(nil, text[spans[2*k]:spans[2*k+1]])
			if len(word) > maxWordBytes {
				p, ok := unlistedByHash[h]
				if !ok {
					if usedPlaces[places[k]] {
						t.Fatalf("trial %d: over-length token reused place %d", trial, places[k])
					}
					unlistedByHash[h] = places[k]
					usedPlaces[places[k]] = true
				} else if places[k] != p {
					t.Fatalf("trial %d: over-length token of hash %d at place %d, want %d", trial, h, places[k], p)
				}

				continue
			}
			s := byWord[string(word)]
			if s == nil {
				if usedPlaces[places[k]] {
					t.Fatalf("trial %d: word %q reused place %d", trial, word, places[k])
				}
				s = &seenWord{word: word, hash: h, place: places[k]}
				byWord[string(word)] = s
				usedPlaces[places[k]] = true
			} else if places[k] != s.place {
				t.Fatalf("trial %d: word %q at place %d, want %d", trial, word, places[k], s.place)
			}
		}
	}
	reps := set.appendReps(nil)
	if len(reps) != len(byWord)+len(unlistedByHash) {
		t.Fatalf("trial %d: %d places, want %d listed + %d unlisted", trial, len(reps), len(byWord), len(unlistedByHash))
	}
	for _, s := range byWord {
		rep := reps[s.place]
		if rep.unlisted {
			t.Fatalf("trial %d: word %q unexpectedly unlisted", trial, s.word)
		}
		if set.keys[s.place] != s.hash {
			t.Fatalf("trial %d: word %q key hash %d, want %d", trial, s.word, set.keys[s.place], s.hash)
		}
		if got := w.ix.words[rep.at : rep.at+uint32(rep.n)]; !bytes.Equal(got, s.word) {
			t.Fatalf("trial %d: word %q kept as %q", trial, s.word, got)
		}
		var head [8]byte
		copy(head[:], s.word)
		if rep.head != binary.LittleEndian.Uint64(head[:]) {
			t.Fatalf("trial %d: head of %q is %x", trial, s.word, rep.head)
		}
	}
	for h, place := range unlistedByHash {
		rep := reps[place]
		if !rep.unlisted {
			t.Fatalf("trial %d: over-length hash %d at place %d is listed", trial, h, place)
		}
		if set.keys[place] != h {
			t.Fatalf("trial %d: over-length place %d key hash %d, want %d", trial, place, set.keys[place], h)
		}
	}
}
