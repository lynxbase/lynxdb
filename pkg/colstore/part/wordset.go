package part

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// wordSet holds the distinct words of a column that the writer collects,
// indexed primarily by token hash in slots. When two distinct words share a
// token hash, the first stays in slots and every other word is kept apart in
// extra (keyed by a process-seeded hash of its folded bytes) with its own
// place, so each word keeps its own postings and row count.
type wordSet struct {
	slots            []wordSlot
	dirty            []uint32
	extra            []wordSlot
	extraCount       int
	extraSeed        maphash.Seed
	keys             []uint64
	overflow         UnlistedSummary
	hasOverflow      bool
	unbounded        bool
	overflowPrefixes []uint64
}

// wordSlot is one word of a wordSet: a hash of 0 marks an empty slot, so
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
	s.unbounded = false
	s.overflowPrefixes = s.overflowPrefixes[:0]
	if len(s.keys) == 0 {
		return
	}
	if len(s.dirty)*8 < len(s.slots) {
		slots := s.slots
		for _, idx := range s.dirty {
			slots[idx] = wordSlot{}
		}
	} else {
		clear(s.slots)
	}
	s.dirty = s.dirty[:0]
	if s.extraCount > 0 {
		clear(s.extra)
		s.extraCount = 0
	}
	s.keys = s.keys[:0]
}

// grow doubles the primary slots, or makes the first ones.
//
//go:noinline
func (s *wordSet) grow() {
	old := s.slots
	s.slots = make([]wordSlot, max(2*len(old), 256))
	s.dirty = s.dirty[:0]
	mask := uint(len(s.slots) - 1)
	for _, sl := range old {
		if sl.hash == 0 {
			continue
		}
		i := uint(sl.hash) & mask
		for s.slots[i].hash != 0 {
			i = (i + 1) & mask
		}
		s.slots[i] = sl
		s.dirty = append(s.dirty, uint32(i))
	}
}

// growExtra doubles the collision-overflow table, or creates it on the first
// hash collision with a fresh per-table seed to prevent hash flooding.
//
//go:noinline
func (s *wordSet) growExtra() {
	old := s.extra
	if len(old) == 0 {
		s.extraSeed = maphash.MakeSeed()
	}
	s.extra = make([]wordSlot, max(2*len(old), 16))
	mask := uint(len(s.extra) - 1)
	for _, sl := range old {
		if sl.hash == 0 {
			continue
		}
		i := uint(sl.hash) & mask
		for s.extra[i].hash != 0 {
			i = (i + 1) & mask
		}
		s.extra[i] = sl
	}
}

//go:noinline
func growUint32(dst []uint32, need int) []uint32 {
	next := make([]uint32, len(dst), max(2*cap(dst), need))
	copy(next, dst)

	return next
}

// addWords takes the tokens of text, whose hashes are hashes and whose starts and
// ends are spans, appends the place of each distinct folded word to dst, and
// separates any words that share a token hash into their own places.
func (w *Writer) addWords(s *wordSet, hashes []uint64, spans []uint32, text []byte, dst []uint32) []uint32 {
	// The hasher bounds a token for each hash; should the two ever differ,
	// none of these words gets a list.
	if len(spans) != 2*len(hashes) {
		return w.addWordsUnbounded(s, hashes, text, dst)
	}
	if len(hashes) == 0 {
		return dst
	}
	if len(s.slots) == 0 {
		s.grow()
	}
	slots := s.slots
	need := len(dst) + len(hashes)
	if cap(dst) < need {
		dst = growUint32(dst, need)
	}
	base := len(dst)
	dst = dst[:need]
	out := dst[base:need]
	_ = out[len(hashes)-1]
	spans = spans[:2*len(hashes)]
	mask := uint(len(slots) - 1)
	for k, h := range hashes {
		if h == 0 {
			h = 1
		}
		i := uint(h) & mask
		for slots[i].hash != 0 && slots[i].hash != h {
			i = (i + 1) & mask
		}
		sl := &slots[i]
		if sl.hash == 0 {
			if 2*(len(s.keys)-s.extraCount+1) > len(slots) {
				s.grow()
				slots = s.slots
				mask = uint(len(slots) - 1)
				i = uint(h) & mask
				for slots[i].hash != 0 {
					i = (i + 1) & mask
				}
				sl = &slots[i]
			}
			*sl = wordSlot{hash: h, place: uint32(len(s.keys)), unlisted: true}
			s.dirty = append(s.dirty, uint32(i))
			s.keys = append(s.keys, h)
			w.newWord(s, sl, text[spans[2*k]:spans[2*k+1]])
			out[k] = sl.place

			continue
		}
		from, to := spans[2*k], spans[2*k+1]
		if !sl.unlisted {
			// A token of eight ASCII bytes or fewer, as most are, is its word
			// when it folds to the word's first eight bytes and is as long.
			n := to - from
			if n <= 8 && int(from)+8 <= len(text) {
				if v := binary.LittleEndian.Uint64(text[from:]) & (^uint64(0) >> (64 - 8*n)); v&asciiHigh == 0 {
					if uint32(sl.n) == n && tokenfilter.FoldASCII(v) == sl.head {
						out[k] = sl.place

						continue
					}
					out[k] = w.addColliding(s, sl, h, text[from:to])

					continue
				}
			}
			token := text[from:to]
			if n <= 8 {
				if f, ok := tokenfilter.FoldedWord(token); ok {
					if uint32(sl.n) == n && f == sl.head {
						out[k] = sl.place

						continue
					}
					out[k] = w.addColliding(s, sl, h, token)

					continue
				}
			}
			word := w.ix.words[sl.at : sl.at+uint32(sl.n)]
			if bytes.Equal(token, word) || tokenfilter.FoldsTo(token, word) {
				out[k] = sl.place

				continue
			}
			out[k] = w.addColliding(s, sl, h, token)

			continue
		}
		out[k] = w.addColliding(s, sl, h, text[from:to])
	}

	return dst
}

// addWordsUnbounded handles the defensive fallback when spans do not bound
// hashes, marking every encountered hash unlisted so no incomplete list is
// ever emitted.
//
//go:noinline
func (w *Writer) addWordsUnbounded(s *wordSet, hashes []uint64, text []byte, dst []uint32) []uint32 {
	s.unbounded = true
	s.overflow.AddAll()
	s.hasOverflow = true
	if !w.opts.NoNgramFilter {
		w.colNgrams.AddText(text)
	}
	if len(hashes) == 0 {
		return dst
	}
	if len(s.slots) == 0 {
		s.grow()
	}
	slots := s.slots
	mask := uint(len(slots) - 1)
	for _, h := range hashes {
		if h == 0 {
			h = 1
		}
		i := uint(h) & mask
		for slots[i].hash != 0 && slots[i].hash != h {
			i = (i + 1) & mask
		}
		sl := &slots[i]
		if sl.hash == 0 {
			if 2*(len(s.keys)-s.extraCount+1) > len(slots) {
				s.grow()
				slots = s.slots
				mask = uint(len(slots) - 1)
				i = uint(h) & mask
				for slots[i].hash != 0 {
					i = (i + 1) & mask
				}
				sl = &slots[i]
			}
			*sl = wordSlot{hash: h, place: uint32(len(s.keys)), unlisted: true}
			s.dirty = append(s.dirty, uint32(i))
			s.keys = append(s.keys, h)
			dst = append(dst, sl.place)

			continue
		}
		w.markSlotUnbounded(s, sl, h)
		dst = append(dst, sl.place)
	}

	return dst
}

// addColliding resolves a token whose token hash h matched primary in s.slots
// without matching primary's folded word (either because two distinct words
// share h, or because primary holds an over-length unlisted sentinel for h).
func (w *Writer) addColliding(s *wordSet, primary *wordSlot, h uint64, token []byte) uint32 {
	if s.unbounded && primary.unlisted {
		w.addOverflow(s, token)

		return primary.place
	}
	ix := &w.ix
	folded := tokenfilter.AppendFolded(ix.foldBuf[:0], token)
	ix.foldBuf = folded
	if len(folded) > maxWordBytes {
		w.recordOverflowFolded(s, folded)
		if primary.unlisted {
			return primary.place
		}

		return s.unlistedExtraPlace(h)
	}
	if 2*(s.extraCount+1) > len(s.extra) {
		s.growExtra()
	}
	extra := s.extra
	eh := maphash.Bytes(s.extraSeed, folded)
	if eh == 0 {
		eh = 1
	}
	mask := uint(len(extra) - 1)
	i := uint(eh) & mask
	for {
		sl := &extra[i]
		if sl.hash == 0 {
			at := len(ix.words)
			ix.words = append(ix.words, folded...)
			place := uint32(len(s.keys))
			s.keys = append(s.keys, h)
			*sl = wordSlot{
				hash:  eh,
				head:  headOf(folded),
				place: place,
				at:    uint32(at),
				n:     uint8(len(folded)),
			}
			s.extraCount++

			return place
		}
		if sl.hash == eh && !sl.unlisted && int(sl.n) == len(folded) && bytes.Equal(ix.words[sl.at:sl.at+uint32(sl.n)], folded) {
			return sl.place
		}
		i = (i + 1) & mask
	}
}

// unlistedExtraPlace returns the shared unlisted place in s.extra for
// over-length tokens whose token hash h is occupied by a short word in s.slots.
func (s *wordSet) unlistedExtraPlace(h uint64) uint32 {
	if 2*(s.extraCount+1) > len(s.extra) {
		s.growExtra()
	}
	extra := s.extra
	eh := maphash.Comparable(s.extraSeed, h)
	if eh == 0 {
		eh = 1
	}
	mask := uint(len(extra) - 1)
	i := uint(eh) & mask
	for {
		sl := &extra[i]
		if sl.hash == 0 {
			place := uint32(len(s.keys))
			s.keys = append(s.keys, h)
			*sl = wordSlot{
				hash:     eh,
				head:     h,
				place:    place,
				unlisted: true,
			}
			s.extraCount++

			return place
		}
		if sl.hash == eh && sl.unlisted && sl.head == h {
			return sl.place
		}
		i = (i + 1) & mask
	}
}

// markSlotUnbounded marks primary and any colliding extra entries of token hash
// h unlisted when spans did not bound hashes.
func (w *Writer) markSlotUnbounded(s *wordSet, primary *wordSlot, h uint64) {
	if !primary.unlisted {
		if primary.n >= tokenfilter.MinPrefixLen {
			s.overflowPrefixes = append(s.overflowPrefixes, tokenfilter.PrefixHashWord(primary.head))
		}
		primary.unlisted = true
	}
	if s.extraCount == 0 {
		return
	}
	for i := range s.extra {
		sl := &s.extra[i]
		if sl.hash == 0 || sl.unlisted || s.keys[sl.place] != h {
			continue
		}
		if sl.n >= tokenfilter.MinPrefixLen {
			s.overflowPrefixes = append(s.overflowPrefixes, tokenfilter.PrefixHashWord(sl.head))
		}
		sl.unlisted = true
	}
}

// recordOverflowFolded records an already-folded overflow word in s.overflow,
// s.overflowPrefixes, and w.colNgrams.
func (w *Writer) recordOverflowFolded(s *wordSet, folded []byte) {
	s.overflow.Add(folded)
	if len(folded) >= tokenfilter.MinPrefixLen {
		s.overflowPrefixes = append(s.overflowPrefixes, tokenfilter.PrefixHash(folded))
	}
	if !w.opts.NoNgramFilter {
		w.colNgrams.AddFoldedToken(folded)
	}
	s.hasOverflow = true
}

// addOverflow folds token and records it in s.overflow.
func (w *Writer) addOverflow(s *wordSet, token []byte) {
	w.ix.foldBuf = tokenfilter.AppendFolded(w.ix.foldBuf[:0], token)
	w.recordOverflowFolded(s, w.ix.foldBuf)
}

// newWord keeps the folded bytes of token as the word of the slot.
func (w *Writer) newWord(s *wordSet, sl *wordSlot, token []byte) {
	ix := &w.ix
	at := len(ix.words)
	ix.words = tokenfilter.AppendFolded(ix.words, token)
	n := len(ix.words) - at
	if n > maxWordBytes {
		w.recordOverflowFolded(s, ix.words[at:])
		ix.words = ix.words[:at]

		return
	}
	sl.head, sl.at, sl.n, sl.unlisted = headOf(ix.words[at:]), uint32(at), uint8(n), false
}

// appendReps appends the word of every place of s, in the order of places.
func (s *wordSet) appendReps(dst []wordRep) []wordRep {
	from := len(dst)
	need := from + len(s.keys)
	if cap(dst) < need {
		grown := make([]wordRep, need, max(2*cap(dst), need))
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:need]
	}
	reps := dst[from:need]
	slots := s.slots
	for _, idx := range s.dirty {
		sl := &slots[idx]
		reps[sl.place] = wordRep{head: sl.head, at: sl.at, n: sl.n, unlisted: sl.unlisted}
	}
	if s.extraCount > 0 {
		for _, sl := range s.extra {
			if sl.hash == 0 {
				continue
			}
			reps[sl.place] = wordRep{head: sl.head, at: sl.at, n: sl.n, unlisted: sl.unlisted}
		}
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
