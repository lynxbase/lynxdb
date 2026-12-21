package part

import (
	"bytes"
	"encoding/binary"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// wordSet holds the distinct tokens of a column that the writer collects,
// as tokenfilter.Set does, with the word of each beside its hash: the
// folded bytes of its first token, the first eight in its slot and all of
// them in the writer's words. A token is told from another of its hash in
// the slot that the lookup reads anyway.
type wordSet struct {
	slots            []wordSlot
	keys             []uint64
	overflow         UnlistedSummary
	hasOverflow      bool
	overflowPrefixes []uint64
}

// wordSlot is one token of a wordSet: a hash of 0 marks an empty slot, so
// that a hash of 0 shares its place with 1, as in tokenfilter.Set.
type wordSlot struct {
	hash, head uint64
	place, at  uint32
	n          uint8
	unlisted   bool
}

// reset empties the set. A set without keys has every slot clear, as a
// token fills a slot only with a key of its own, so that the many columns
// that keep no words leave the slots of a large one alone.
func (s *wordSet) reset() {
	s.overflow = UnlistedSummary{}
	s.hasOverflow = false
	s.overflowPrefixes = s.overflowPrefixes[:0]
	if len(s.keys) == 0 {
		return
	}
	clear(s.slots)
	s.keys = s.keys[:0]
}

// grow doubles the slots, or makes the first ones.
func (s *wordSet) grow() {
	old := s.slots
	s.slots = make([]wordSlot, max(2*len(old), 256))
	mask := uint64(len(s.slots) - 1)
	for _, sl := range old {
		if sl.hash == 0 {
			continue
		}
		i := sl.hash & mask
		for s.slots[i].hash != 0 {
			i = (i + 1) & mask
		}
		s.slots[i] = sl
	}
}

// addWords takes the tokens of text, whose hashes are hashes and whose starts and
// ends are spans, appends the place of each among the keys to dst, and marks
// a place unlisted when a token of it folds to other bytes than its word.
func (w *Writer) addWords(s *wordSet, hashes []uint64, spans []uint32, text []byte, dst []uint32) []uint32 {
	// The hasher bounds a token for each hash; should the two ever differ,
	// none of these words gets a list.
	bounded := len(spans) == 2*len(hashes)
	if !bounded {
		s.overflow.AddAll()
		s.hasOverflow = true
		if !w.opts.NoNgramFilter {
			w.colNgrams.AddText(text)
		}
	}
	for k, h := range hashes {
		if h == 0 {
			h = 1
		}
		if 2*(len(s.keys)+1) > len(s.slots) {
			s.grow()
		}
		mask := uint64(len(s.slots) - 1)
		i := h & mask
		for s.slots[i].hash != 0 && s.slots[i].hash != h {
			i = (i + 1) & mask
		}
		sl := &s.slots[i]
		if sl.hash == 0 {
			*sl = wordSlot{hash: h, place: uint32(len(s.keys)), unlisted: true}
			s.keys = append(s.keys, h)
			if bounded {
				w.newWord(s, sl, text[spans[2*k]:spans[2*k+1]])
			}
			dst = append(dst, sl.place)

			continue
		}
		dst = append(dst, sl.place)
		if sl.unlisted {
			if bounded {
				w.addOverflow(s, text[spans[2*k]:spans[2*k+1]])
			}

			continue
		}
		if !bounded {
			sl.unlisted = true

			continue
		}
		from, to := spans[2*k], spans[2*k+1]
		// A token of eight ASCII bytes or fewer, as most are, is its word
		// when it folds to the word's first eight bytes and is as long.
		if n := to - from; n <= 8 && int(from)+8 <= len(text) {
			if v := binary.LittleEndian.Uint64(text[from:]) & (^uint64(0) >> (64 - 8*n)); v&asciiHigh == 0 {
				if uint32(sl.n) != n || tokenfilter.FoldASCII(v) != sl.head {
					w.markUnlisted(s, sl, text[from:to])
				}

				continue
			}
		}
		token := text[from:to]
		word := w.ix.words[sl.at : sl.at+uint32(sl.n)]
		switch f, ok := tokenfilter.FoldedWord(token); {
		case ok:
			if int(sl.n) != len(token) || f != sl.head {
				w.markUnlisted(s, sl, token)
			}
		case bytes.Equal(token, word):
			// A token that is its word's bytes, as one without case is,
			// folds to them: folding a folded word gives it again.
		case !tokenfilter.FoldsTo(token, word):
			w.markUnlisted(s, sl, token)
		}
	}

	return dst
}

// markUnlisted marks a colliding slot unlisted and records both its existing
// word and the colliding token in the column's overflow summary.
func (w *Writer) markUnlisted(s *wordSet, sl *wordSlot, token []byte) {
	sl.unlisted = true
	existing := w.ix.words[sl.at : sl.at+uint32(sl.n)]
	s.overflow.Add(existing)
	if sl.n >= tokenfilter.MinPrefixLen {
		s.overflowPrefixes = append(s.overflowPrefixes, tokenfilter.PrefixHashWord(sl.head))
	}
	if !w.opts.NoNgramFilter {
		w.colNgrams.AddFoldedToken(existing)
	}
	w.addOverflow(s, token)
}

// addOverflow folds token and records it in s.overflow.
func (w *Writer) addOverflow(s *wordSet, token []byte) {
	w.ix.foldBuf = tokenfilter.AppendFolded(w.ix.foldBuf[:0], token)
	s.overflow.Add(w.ix.foldBuf)
	if len(w.ix.foldBuf) >= tokenfilter.MinPrefixLen {
		s.overflowPrefixes = append(s.overflowPrefixes, tokenfilter.PrefixHash(w.ix.foldBuf))
	}
	if !w.opts.NoNgramFilter {
		w.colNgrams.AddFoldedToken(w.ix.foldBuf)
	}
	s.hasOverflow = true
}

// newWord keeps the folded bytes of token as the word of the slot.
func (w *Writer) newWord(s *wordSet, sl *wordSlot, token []byte) {
	ix := &w.ix
	at := len(ix.words)
	ix.words = tokenfilter.AppendFolded(ix.words, token)
	n := len(ix.words) - at
	if n > maxWordBytes {
		s.overflow.Add(ix.words[at:])
		s.overflowPrefixes = append(s.overflowPrefixes, tokenfilter.PrefixHash(ix.words[at:]))
		if !w.opts.NoNgramFilter {
			w.colNgrams.AddFoldedToken(ix.words[at:])
		}
		s.hasOverflow = true
		ix.words = ix.words[:at]

		return
	}
	sl.head, sl.at, sl.n, sl.unlisted = headOf(ix.words[at:]), uint32(at), uint8(n), false
}

// appendReps appends the word of every place of s, in the order of places.
func (s *wordSet) appendReps(dst []wordRep) []wordRep {
	from := len(dst)
	for range s.keys {
		dst = append(dst, wordRep{})
	}
	reps := dst[from:]
	for _, sl := range s.slots {
		if sl.hash == 0 {
			continue
		}
		reps[sl.place] = wordRep{head: sl.head, at: sl.at, n: sl.n, unlisted: sl.unlisted}
	}

	return dst
}

// headOf returns the first eight bytes of word, little-endian, those past
// its end zero.
func headOf(word []byte) uint64 {
	var head [8]byte
	copy(head[:], word)

	return binary.LittleEndian.Uint64(head[:])
}
