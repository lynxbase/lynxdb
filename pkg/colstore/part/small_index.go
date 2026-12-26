package part

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"slices"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	smallColConst uint8 = iota
	smallColDict
	smallColFlat
)

const (
	smallFlagSeen uint8 = 1 << iota
	smallFlagMulti
	smallFlagAllRows
)

// allRowsPostings marks an indexToken in buildSmallIndex whose posting list is
// every row [0..blockRows-1] of the block, served from ix.allRowsIDs without
// materializing blockRows entries in ix.postings.
const allRowsPostings uint32 = ^uint32(0)

// smallColumn describes one small string or variant column (< columnBytes,
// sharing the block's noPath token filter) collected for the block's shared
// small-column WordIndex.
type smallColumn struct {
	kind      uint8
	rawWords  bool
	col       *shred.Column
	length    uint32
	rawBytes  int
	rawFrom   int
	rawTo     int
	pairsFrom int
	pairsTo   int
	codesFrom int
	codesTo   int
	entries   int
}

// smallRawWord is the compact 16-byte staged descriptor of one local word on
// a parallel column worker; n == 0 marks an unlisted (> maxWordBytes) word.
type smallRawWord struct {
	hash uint64
	at   uint32
	n    uint8
}

// smallBuffers holds reusable per-block buffers for collecting and building
// the shared small-column WordIndex across all small columns of a block.
type smallBuffers struct {
	wordSet   wordSet
	words     []byte
	rawWords  []smallRawWord
	cols      []smallColumn
	constToks []uint32
	pairToks  []uint32
	pairIDs   []uint16
	dictCodes []uint16
	textBytes int
	rawBytes  int

	// Scratch reused across columns and blocks.
	localReps     []wordRep
	tokMap        []uint32
	seenVal       []uint32
	entryRows     []uint32
	colRows       []uint32
	touched       []uint32
	upperRows     []uint32
	rawOcc        []uint32
	maxColRows    []uint32
	colFlags      []uint8
	candOf        []uint32
	candWord      []uint32
	candBitmapIdx []int32
	candBitmaps   []uint64
	candPostAt    []uint32
	candPostNext  []uint32
	candPostings  []uint16
	dictEntryHead []uint32
	dictEntryFill []uint32
	dictEntryToks []uint32
	dedupBits     vec.Bitmap
	allRowsIDs    []uint32
	foldBuf       []byte
	scale         float32
}

func (sm *smallBuffers) reset() {
	sm.wordSet.reset()
	sm.words = sm.words[:0]
	sm.rawWords = sm.rawWords[:0]
	for i := range sm.cols {
		sm.cols[i].col = nil
	}
	sm.cols = sm.cols[:0]
	sm.constToks = sm.constToks[:0]
	sm.pairToks = sm.pairToks[:0]
	sm.pairIDs = sm.pairIDs[:0]
	sm.dictCodes = sm.dictCodes[:0]
	sm.textBytes = 0
	sm.rawBytes = 0
}

func (sm *smallBuffers) clearRefs() {
	cols := sm.cols[:cap(sm.cols)]
	for i := range cols {
		cols[i].col = nil
	}
}

func (sm *smallBuffers) held() int {
	return int(unsafe.Sizeof(wordSlot{}))*(cap(sm.wordSet.slots)+cap(sm.wordSet.extra)) +
		8*(cap(sm.wordSet.keys)+cap(sm.wordSet.overflowPrefixes)) + 4*cap(sm.wordSet.dirty) +
		int(unsafe.Sizeof(wordRep{}))*cap(sm.localReps) +
		int(unsafe.Sizeof(smallRawWord{}))*cap(sm.rawWords) +
		cap(sm.words) + int(unsafe.Sizeof(smallColumn{}))*cap(sm.cols) +
		4*(cap(sm.constToks)+cap(sm.pairToks)+cap(sm.tokMap)+cap(sm.seenVal)+cap(sm.entryRows)+
			cap(sm.colRows)+cap(sm.touched)+cap(sm.upperRows)+cap(sm.rawOcc)+cap(sm.maxColRows)+
			cap(sm.candOf)+cap(sm.candWord)+cap(sm.candBitmapIdx)+cap(sm.candPostAt)+cap(sm.candPostNext)+
			cap(sm.dictEntryHead)+cap(sm.dictEntryFill)+cap(sm.dictEntryToks)+cap(sm.allRowsIDs)) +
		2*(cap(sm.pairIDs)+cap(sm.dictCodes)+cap(sm.candPostings)) +
		8*(cap(sm.candBitmaps)+cap(sm.dedupBits)) +
		cap(sm.colFlags) + cap(sm.foldBuf)
}

func (w *Writer) collectsSmall() bool {
	return !w.opts.NoTokenFilter && !w.opts.NoWordIndex && !w.dry
}

// internFolded inserts an already-folded word (len <= maxWordBytes) with token
// hash h and 8-byte head into sm.wordSet and returns its place.
func (sm *smallBuffers) internFolded(h, head uint64, word []byte) uint32 {
	s := &sm.wordSet
	if h == 0 {
		h = 1
	}
	if len(s.slots) == 0 {
		s.grow()
	}
	slots := s.slots
	mask := uint(len(slots) - 1)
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
		at := len(sm.words)
		sm.words = append(sm.words, word...)
		place := uint32(len(s.keys))
		s.keys = append(s.keys, h)
		*sl = wordSlot{
			hash:  h,
			head:  head,
			place: place,
			at:    uint32(at),
			n:     uint8(len(word)),
		}
		s.dirty = append(s.dirty, uint32(i))

		return place
	}
	if !sl.unlisted && int(sl.n) == len(word) && sl.head == head &&
		(len(word) <= 8 || bytes.Equal(sm.words[sl.at:sl.at+uint32(sl.n)], word)) {
		return sl.place
	}
	// Hash collision (two distinct words sharing the same token hash):
	// keep each distinct word in s.extra keyed by a per-table maphash.
	if 2*(s.extraCount+1) > len(s.extra) {
		s.growExtra()
	}
	extra := s.extra
	eh := maphash.Bytes(s.extraSeed, word)
	if eh == 0 {
		eh = 1
	}
	emask := uint(len(extra) - 1)
	ei := uint(eh) & emask
	for {
		esl := &extra[ei]
		if esl.hash == 0 {
			at := len(sm.words)
			sm.words = append(sm.words, word...)
			place := uint32(len(s.keys))
			s.keys = append(s.keys, h)
			*esl = wordSlot{
				hash:  eh,
				head:  head,
				place: place,
				at:    uint32(at),
				n:     uint8(len(word)),
			}
			s.extraCount++

			return place
		}
		if esl.hash == eh && !esl.unlisted && int(esl.n) == len(word) &&
			bytes.Equal(sm.words[esl.at:esl.at+uint32(esl.n)], word) {
			return esl.place
		}
		ei = (ei + 1) & emask
	}
}

// mergeOverflow folds src's overflow summary and unbounded flag into sm.
func (sm *smallBuffers) mergeOverflow(src *wordSet) {
	if !src.hasOverflow && !src.unbounded {
		return
	}
	sm.wordSet.hasOverflow = true
	if src.unbounded {
		sm.wordSet.unbounded = true
		sm.wordSet.overflow.AddAll()

		return
	}
	sm.wordSet.overflow.orFrom(&src.overflow)
}

func (s *UnlistedSummary) orFrom(other *UnlistedSummary) {
	if other.saturated {
		s.AddAll()

		return
	}
	if s.saturated {
		return
	}
	// If either side holds non-hex words without v2 bitmaps (e.g., from a
	// legacy 80B/120B summary), drop v2 so merged queries fall back safely to
	// the complete v1 summary without false negatives.
	sLostV2 := !s.hasV2 && s.anyChar&^hexCharMask != 0
	oLostV2 := !other.hasV2 && other.anyChar&^hexCharMask != 0
	s.lenMask |= other.lenMask
	s.pos0 |= other.pos0
	s.pos1 |= other.pos1
	s.pos2 |= other.pos2
	s.anyChar |= other.anyChar
	s.prefix2 |= other.prefix2
	s.prefix3[0] |= other.prefix3[0]
	s.prefix3[1] |= other.prefix3[1]
	s.prefix4[0] |= other.prefix4[0]
	s.prefix4[1] |= other.prefix4[1]
	s.lastChar |= other.lastChar
	s.trigram3[0] |= other.trigram3[0]
	s.trigram3[1] |= other.trigram3[1]
	s.trigram3[2] |= other.trigram3[2]
	s.trigram3[3] |= other.trigram3[3]
	if sLostV2 || oLostV2 {
		s.hasV2 = false

		return
	}
	if other.hasV2 {
		s.hasV2 = true
		s.nhLenMask |= other.nhLenMask
		s.nhPos0 |= other.nhPos0
		s.nhPos1 |= other.nhPos1
		s.nhPos2 |= other.nhPos2
		s.nhLastChar |= other.nhLastChar
		s.nhAnyChar |= other.nhAnyChar
		s.nhPrefix2 |= other.nhPrefix2
		for i := range s.nhPrefix3 {
			s.nhPrefix3[i] |= other.nhPrefix3[i]
		}
		for i := range s.nhPrefix4 {
			s.nhPrefix4[i] |= other.nhPrefix4[i]
		}
		for i := range s.nhSuffix3 {
			s.nhSuffix3[i] |= other.nhSuffix3[i]
		}
		for i := range s.nhSuffix4 {
			s.nhSuffix4[i] |= other.nhSuffix4[i]
		}
		for i := range s.nhTrigram3 {
			s.nhTrigram3[i] |= other.nhTrigram3[i]
		}
	}
}

// addSmallFromCollected transfers a small column's already-tokenized words and
// value/entry pairs from w.ix into w.small, then rewinds w.ix.
func (w *Writer) addSmallFromCollected(c *shred.Column, ent *dirEntry, pairs int, idKind uint8) {
	ix, sm := &w.ix, &w.small
	sm.mergeOverflow(&ix.wordSet)
	nLocal := len(ix.wordSet.keys)
	toks := ix.pairTokens[pairs:]
	ids := ix.pairIDs[pairs:]
	if nLocal == 0 || len(toks) == 0 {
		sm.cols = append(sm.cols, smallColumn{kind: smallColConst, col: c, length: ent.length, rawBytes: len(c.Data)})
		sm.textBytes += int(ent.length)
		sm.rawBytes += len(c.Data)
		ix.pairTokens, ix.pairIDs, ix.words = ix.pairTokens[:pairs], ix.pairIDs[:pairs], ix.words[:ix.wordsFrom]

		return
	}
	// On parallel column workers, avoid building a worker-local hash table
	// (sm.wordSet) and double-interning every token; instead stage the column's
	// already-deduplicated local words and pairs directly for single-pass
	// interning into the parent writer's sm.wordSet in deterministic task order.
	if w.parallelCol {
		w.stageSmallRaw(c, ent, pairs, idKind)

		return
	}
	// Build local place -> wordRep lookup (only for this column) and map each
	// local word into sm.wordSet lazily in exact first-occurrence order so
	// sequential and parallel builds assign identical word IDs.
	sm.localReps = ix.wordSet.appendReps(sm.localReps[:0])
	localReps := sm.localReps
	localKeys := ix.wordSet.keys
	const unmapped = ^uint32(0)
	const skipTok = ^uint32(0) - 1
	tokMap := grow(sm.tokMap, nLocal)
	for i := range tokMap {
		tokMap[i] = unmapped
	}
	seenVal := grow(sm.seenVal, nLocal)
	clear(seenVal)
	sm.tokMap, sm.seenVal = tokMap, seenVal

	internLocal := func(lt uint32) uint32 {
		if m := tokMap[lt]; m != unmapped {
			return m
		}
		r := &localReps[lt]
		if r.unlisted || r.n == 0 {
			tokMap[lt] = skipTok

			return skipTok
		}
		m := sm.internFolded(localKeys[lt], r.head, ix.words[r.at:r.at+uint32(r.n)])
		tokMap[lt] = m

		return m
	}

	switch {
	case ent.enc == encConst:
		from := len(sm.constToks)
		sm.constToks = slices.Grow(sm.constToks, nLocal)
		for _, lt := range toks {
			if seenVal[lt] != 0 {
				continue
			}
			seenVal[lt] = 1
			if st := internLocal(lt); st != skipTok {
				sm.constToks = append(sm.constToks, st)
			}
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColConst,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			pairsFrom: from,
			pairsTo:   len(sm.constToks),
		})
	case idKind == 2:
		pairsFrom := len(sm.pairToks)
		sm.pairToks = slices.Grow(sm.pairToks, len(toks))
		sm.pairIDs = slices.Grow(sm.pairIDs, len(toks))
		for k, lt := range toks {
			entryRank := ids[k]
			if seenVal[lt] == entryRank+1 {
				continue
			}
			seenVal[lt] = entryRank + 1
			if st := internLocal(lt); st != skipTok {
				sm.pairToks = append(sm.pairToks, st)
				sm.pairIDs = append(sm.pairIDs, uint16(entryRank))
			}
		}
		codesFrom := len(sm.dictCodes)
		sm.dictCodes = slices.Grow(sm.dictCodes, len(w.dict.codes))
		rank := w.dict.rank
		for _, code := range w.dict.codes {
			sm.dictCodes = append(sm.dictCodes, uint16(rank[code]))
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColDict,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			pairsFrom: pairsFrom,
			pairsTo:   len(sm.pairToks),
			codesFrom: codesFrom,
			codesTo:   len(sm.dictCodes),
			entries:   len(w.dict.order),
		})
	default:
		pairsFrom := len(sm.pairToks)
		sm.pairToks = slices.Grow(sm.pairToks, len(toks))
		sm.pairIDs = slices.Grow(sm.pairIDs, len(toks))
		if !c.Sparse {
			for k, lt := range toks {
				valIdx := ids[k]
				if seenVal[lt] == valIdx+1 {
					continue
				}
				seenVal[lt] = valIdx + 1
				if st := internLocal(lt); st != skipTok {
					sm.pairToks = append(sm.pairToks, st)
					sm.pairIDs = append(sm.pairIDs, uint16(valIdx))
				}
			}
		} else {
			for k, lt := range toks {
				valIdx := ids[k]
				if seenVal[lt] == valIdx+1 {
					continue
				}
				seenVal[lt] = valIdx + 1
				if st := internLocal(lt); st != skipTok {
					sm.pairToks = append(sm.pairToks, st)
					sm.pairIDs = append(sm.pairIDs, uint16(c.Row(int(valIdx))))
				}
			}
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColFlat,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			pairsFrom: pairsFrom,
			pairsTo:   len(sm.pairToks),
		})
	}
	sm.textBytes += int(ent.length)
	sm.rawBytes += len(c.Data)
	ix.pairTokens, ix.pairIDs, ix.words = ix.pairTokens[:pairs], ix.pairIDs[:pairs], ix.words[:ix.wordsFrom]
}

// stageSmallRaw stages a small column's deduplicated local words and pairs on
// a parallel column worker without allocating or probing a worker-local
// smallBuffers.wordSet hash table.
func (w *Writer) stageSmallRaw(c *shred.Column, ent *dirEntry, pairs int, idKind uint8) {
	ix, sm := &w.ix, &w.small
	nLocal := len(ix.wordSet.keys)
	toks := ix.pairTokens[pairs:]
	ids := ix.pairIDs[pairs:]
	wordsBase := uint32(len(sm.words))
	ixWordsFrom := uint32(ix.wordsFrom)
	sm.words = append(sm.words, ix.words[ix.wordsFrom:]...)
	rawFrom := len(sm.rawWords)
	rawTo := rawFrom + nLocal
	if cap(sm.rawWords) < rawTo {
		grown := make([]smallRawWord, rawTo, max(2*cap(sm.rawWords), rawTo))
		copy(grown, sm.rawWords)
		sm.rawWords = grown
	} else {
		sm.rawWords = sm.rawWords[:rawTo]
		clear(sm.rawWords[rawFrom:rawTo])
	}
	localWords := sm.rawWords[rawFrom:rawTo]
	s := &ix.wordSet
	slots := s.slots
	keys := s.keys
	for _, idx := range s.dirty {
		sl := &slots[idx]
		if sl.unlisted || sl.n == 0 {
			continue
		}
		localWords[sl.place] = smallRawWord{
			hash: keys[sl.place],
			at:   wordsBase + (sl.at - ixWordsFrom),
			n:    sl.n,
		}
	}
	if s.extraCount > 0 {
		for i := range s.extra {
			sl := &s.extra[i]
			if sl.hash == 0 || sl.unlisted || sl.n == 0 {
				continue
			}
			localWords[sl.place] = smallRawWord{
				hash: keys[sl.place],
				at:   wordsBase + (sl.at - ixWordsFrom),
				n:    sl.n,
			}
		}
	}

	seenVal := grow(sm.seenVal, nLocal)
	clear(seenVal)
	sm.seenVal = seenVal

	switch {
	case ent.enc == encConst:
		from := len(sm.constToks)
		sm.constToks = slices.Grow(sm.constToks, nLocal)
		for _, lt := range toks {
			if seenVal[lt] != 0 {
				continue
			}
			seenVal[lt] = 1
			if localWords[lt].n > 0 {
				sm.constToks = append(sm.constToks, lt)
			}
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColConst,
			rawWords:  true,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			rawFrom:   rawFrom,
			rawTo:     rawTo,
			pairsFrom: from,
			pairsTo:   len(sm.constToks),
		})
	case idKind == 2:
		pairsFrom := len(sm.pairToks)
		sm.pairToks = slices.Grow(sm.pairToks, len(toks))
		sm.pairIDs = slices.Grow(sm.pairIDs, len(toks))
		for k, lt := range toks {
			entryRank := ids[k]
			if seenVal[lt] == entryRank+1 {
				continue
			}
			seenVal[lt] = entryRank + 1
			if localWords[lt].n > 0 {
				sm.pairToks = append(sm.pairToks, lt)
				sm.pairIDs = append(sm.pairIDs, uint16(entryRank))
			}
		}
		codesFrom := len(sm.dictCodes)
		sm.dictCodes = slices.Grow(sm.dictCodes, len(w.dict.codes))
		rank := w.dict.rank
		for _, code := range w.dict.codes {
			sm.dictCodes = append(sm.dictCodes, uint16(rank[code]))
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColDict,
			rawWords:  true,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			rawFrom:   rawFrom,
			rawTo:     rawTo,
			pairsFrom: pairsFrom,
			pairsTo:   len(sm.pairToks),
			codesFrom: codesFrom,
			codesTo:   len(sm.dictCodes),
			entries:   len(w.dict.order),
		})
	default:
		pairsFrom := len(sm.pairToks)
		sm.pairToks = slices.Grow(sm.pairToks, len(toks))
		sm.pairIDs = slices.Grow(sm.pairIDs, len(toks))
		if !c.Sparse {
			for k, lt := range toks {
				valIdx := ids[k]
				if seenVal[lt] == valIdx+1 {
					continue
				}
				seenVal[lt] = valIdx + 1
				if localWords[lt].n > 0 {
					sm.pairToks = append(sm.pairToks, lt)
					sm.pairIDs = append(sm.pairIDs, uint16(valIdx))
				}
			}
		} else {
			for k, lt := range toks {
				valIdx := ids[k]
				if seenVal[lt] == valIdx+1 {
					continue
				}
				seenVal[lt] = valIdx + 1
				if localWords[lt].n > 0 {
					sm.pairToks = append(sm.pairToks, lt)
					sm.pairIDs = append(sm.pairIDs, uint16(c.Row(int(valIdx))))
				}
			}
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColFlat,
			rawWords:  true,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			rawFrom:   rawFrom,
			rawTo:     rawTo,
			pairsFrom: pairsFrom,
			pairsTo:   len(sm.pairToks),
		})
	}
	sm.textBytes += int(ent.length)
	sm.rawBytes += len(c.Data)
	ix.pairTokens, ix.pairIDs, ix.words = ix.pairTokens[:pairs], ix.pairIDs[:pairs], ix.words[:ix.wordsFrom]
}

// internSingleASCII folds and interns a single ASCII token ([0-9a-zA-Z]+) into
// sm.wordSet, recording > maxWordBytes tokens in sm.wordSet.overflow.
func (sm *smallBuffers) internSingleASCII(val []byte) (uint32, bool) {
	if len(val) == 0 {
		return 0, false
	}
	if len(val) > maxWordBytes {
		sm.foldBuf = foldASCIIBytes(sm.foldBuf[:0], val)
		sm.wordSet.overflow.Add(sm.foldBuf)
		sm.wordSet.hasOverflow = true

		return 0, false
	}
	tokHash, _, _ := tokenfilter.HashSingleASCIIToken(val)
	if len(val) <= 8 {
		var buf [8]byte
		copy(buf[:], val)
		head := tokenfilter.FoldASCII(binary.LittleEndian.Uint64(buf[:]))
		binary.LittleEndian.PutUint64(buf[:], head)

		return sm.internFolded(tokHash, head, buf[:len(val)]), true
	}
	sm.foldBuf = foldASCIIBytes(sm.foldBuf[:0], val)

	return sm.internFolded(tokHash, headOf(sm.foldBuf), sm.foldBuf), true
}

func foldASCIIBytes(dst, src []byte) []byte {
	dst = slices.Grow(dst, len(src))[:len(src)]
	for i, b := range src {
		if b >= 'A' && b <= 'Z' {
			b |= 0x20
		}
		dst[i] = b
	}

	return dst
}

// addSmallSingleToken records a small single-token string column (every
// non-empty value is one ASCII token) directly into w.small without running
// the general tokenizer.
func (w *Writer) addSmallSingleToken(c *shred.Column, ent *dirEntry, idKind uint8) {
	sm := &w.small
	switch {
	case ent.enc == encConst:
		from := len(sm.constToks)
		if st, ok := sm.internSingleASCII(ent.constVal); ok {
			sm.constToks = append(sm.constToks, st)
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColConst,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			pairsFrom: from,
			pairsTo:   len(sm.constToks),
		})
	case ent.enc == encDict || idKind == 2:
		pairsFrom := len(sm.pairToks)
		for rankIdx, entry := range w.dict.order {
			if st, ok := sm.internSingleASCII(c.Bytes(int(w.dict.first[entry]))); ok {
				sm.pairToks = append(sm.pairToks, st)
				sm.pairIDs = append(sm.pairIDs, uint16(rankIdx))
			}
		}
		codesFrom := len(sm.dictCodes)
		rank := w.dict.rank
		for _, code := range w.dict.codes {
			sm.dictCodes = append(sm.dictCodes, uint16(rank[code]))
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColDict,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			pairsFrom: pairsFrom,
			pairsTo:   len(sm.pairToks),
			codesFrom: codesFrom,
			codesTo:   len(sm.dictCodes),
			entries:   len(w.dict.order),
		})
	default:
		pairsFrom := len(sm.pairToks)
		for i := 0; i < c.Count; i++ {
			if st, ok := sm.internSingleASCII(c.Bytes(i)); ok {
				sm.pairToks = append(sm.pairToks, st)
				sm.pairIDs = append(sm.pairIDs, uint16(c.Row(i)))
			}
		}
		sm.cols = append(sm.cols, smallColumn{
			kind:      smallColFlat,
			col:       c,
			length:    ent.length,
			rawBytes:  len(c.Data),
			pairsFrom: pairsFrom,
			pairsTo:   len(sm.pairToks),
		})
	}
	sm.textBytes += int(ent.length)
	sm.rawBytes += len(c.Data)
}

// addSmallFlatDirect tokenizes every value of a small string column directly
// into w.small (used for tiny encShared/encSharedResidual columns where !sp.merged).
func (w *Writer) addSmallFlatDirect(c *shred.Column, length uint32) {
	sm := &w.small
	pairsFrom := len(sm.pairToks)
	for i := 0; i < c.Count; i++ {
		w.addSmallValueTokens(c.Bytes(i), uint16(c.Row(i)))
	}
	sm.cols = append(sm.cols, smallColumn{
		kind:      smallColFlat,
		col:       c,
		length:    length,
		rawBytes:  len(c.Data),
		pairsFrom: pairsFrom,
		pairsTo:   len(sm.pairToks),
	})
	sm.textBytes += int(length)
	sm.rawBytes += len(c.Data)
}

// addSmallValueTokens tokenizes one string value and appends deduplicated
// (wordID, rowID) pairs into w.small.
func (w *Writer) addSmallValueTokens(val []byte, row uint16) {
	sm := &w.small
	w.hashes, w.ix.spans = tokenfilter.AppendHashesSpans(w.hashes[:0], w.ix.spans[:0], val)
	if len(w.ix.spans) != 2*len(w.hashes) {
		sm.wordSet.unbounded = true
		sm.wordSet.hasOverflow = true
		sm.wordSet.overflow.AddAll()

		return
	}
	start := len(sm.pairToks)
	for k, h := range w.hashes {
		tok := val[w.ix.spans[2*k]:w.ix.spans[2*k+1]]
		folded := tokenfilter.AppendFolded(sm.foldBuf[:0], tok)
		sm.foldBuf = folded
		if len(folded) == 0 {
			continue
		}
		if len(folded) > maxWordBytes {
			sm.wordSet.overflow.Add(folded)
			sm.wordSet.hasOverflow = true

			continue
		}
		st := sm.internFolded(h, headOf(folded), folded)
		dup := false
		for _, prev := range sm.pairToks[start:] {
			if prev == st {
				dup = true

				break
			}
		}
		if !dup {
			sm.pairToks = append(sm.pairToks, st)
			sm.pairIDs = append(sm.pairIDs, row)
		}
	}
}

// addSmallMergedShared records tokens of a tiny merged encShared /
// encSharedResidual column before sp.block/sp.from/sp.resData are cleared.
// It returns a rollback handle in case the final encoded chunk reaches columnBytes.
func (w *Writer) addSmallMergedShared(c *shred.Column, sp *sharedPlan, codes []uint32) (colIdx, pairsFrom int, ok bool) {
	sm := &w.small
	pairsFrom = len(sm.pairToks)
	sentinel := uint32(sp.codes)
	resIdx := 0
	// Walk runs in row order so pairIDs are strictly ascending by row.
	i := 0
	for _, run := range sp.from {
		if run.src < 0 {
			for end := i + int(run.n); i < end; i++ {
				if codes[i] == sentinel && resIdx+1 < len(sp.resOffs) {
					val := sp.resData[sp.resOffs[resIdx]:sp.resOffs[resIdx+1]]
					w.addSmallValueTokens(val, uint16(c.Row(i)))
					resIdx++
				}
			}

			continue
		}
		for end := i + int(run.n); i < end; i++ {
			if codes[i] == sentinel {
				if resIdx+1 < len(sp.resOffs) {
					val := sp.resData[sp.resOffs[resIdx]:sp.resOffs[resIdx+1]]
					w.addSmallValueTokens(val, uint16(c.Row(i)))
					resIdx++
				}

				continue
			}
			var val []byte
			if int(run.src) == len(sp.srcs) {
				val = sp.set.numbered(sp.local[i])
			} else {
				var cur *excPageCursor
				if int(run.src) < len(sp.walk) {
					cur = &sp.walk[run.src].excCur
				}
				var err error
				if w.e.tmp, err = sp.srcs[run.src].dict.entryCached(w.e.tmp[:0], int(sp.local[i]), cur); err != nil {
					w.err = err

					return 0, 0, false
				}
				val = w.e.tmp
			}
			w.addSmallValueTokens(val, uint16(c.Row(i)))
		}
	}
	colIdx = len(sm.cols)
	sm.cols = append(sm.cols, smallColumn{
		kind:      smallColFlat,
		col:       c,
		rawBytes:  c.Count * sp.layout.stride,
		pairsFrom: pairsFrom,
		pairsTo:   len(sm.pairToks),
	})

	return colIdx, pairsFrom, true
}

// addSmallMergedAllResidual records a tiny merged encShared column whose every
// row was a residual (emitted as encFlat directly from sp.resData/sp.resOffs).
func (w *Writer) addSmallMergedAllResidual(c *shred.Column, sp *sharedPlan) (colIdx, pairsFrom int) {
	sm := &w.small
	pairsFrom = len(sm.pairToks)
	for r := 0; r+1 < len(sp.resOffs); r++ {
		val := sp.resData[sp.resOffs[r]:sp.resOffs[r+1]]
		w.addSmallValueTokens(val, uint16(c.Row(r)))
	}
	colIdx = len(sm.cols)
	sm.cols = append(sm.cols, smallColumn{
		kind:      smallColFlat,
		col:       c,
		rawBytes:  len(sp.resData),
		pairsFrom: pairsFrom,
		pairsTo:   len(sm.pairToks),
	})

	return colIdx, pairsFrom
}

// mergeSmallFromWorker merges one smallColumn from worker src into dst in
// deterministic column order, preserving exact first-occurrence word IDs.
func mergeSmallFromWorker(dst, src *smallBuffers, sc *smallColumn, srcReps []wordRep, srcTokMap []uint32) {
	dst.mergeOverflow(&src.wordSet)
	const unmapped = ^uint32(0)
	var intern func(uint32) uint32
	if sc.rawWords {
		raws := src.rawWords[sc.rawFrom:sc.rawTo]
		tokMap := grow(dst.tokMap, len(raws))
		for i := range tokMap {
			tokMap[i] = unmapped
		}
		dst.tokMap = tokMap
		intern = func(lt uint32) uint32 {
			if m := tokMap[lt]; m != unmapped {
				return m
			}
			rw := &raws[lt]
			word := src.words[rw.at : rw.at+uint32(rw.n)]
			m := dst.internFolded(rw.hash, headOf(word), word)
			tokMap[lt] = m

			return m
		}
	} else {
		reps := srcReps
		keys := src.wordSet.keys
		tokMap := srcTokMap
		intern = func(lt uint32) uint32 {
			if m := tokMap[lt]; m != unmapped {
				return m
			}
			r := &reps[lt]
			m := dst.internFolded(keys[lt], r.head, src.words[r.at:r.at+uint32(r.n)])
			tokMap[lt] = m

			return m
		}
	}
	switch sc.kind {
	case smallColConst:
		from := len(dst.constToks)
		dst.constToks = slices.Grow(dst.constToks, sc.pairsTo-sc.pairsFrom)
		for _, lt := range src.constToks[sc.pairsFrom:sc.pairsTo] {
			dst.constToks = append(dst.constToks, intern(lt))
		}
		dst.cols = append(dst.cols, smallColumn{
			kind:      smallColConst,
			col:       sc.col,
			length:    sc.length,
			rawBytes:  sc.rawBytes,
			pairsFrom: from,
			pairsTo:   len(dst.constToks),
		})
	case smallColDict:
		pairsFrom := len(dst.pairToks)
		nPairs := sc.pairsTo - sc.pairsFrom
		dst.pairToks = slices.Grow(dst.pairToks, nPairs)
		dst.pairIDs = slices.Grow(dst.pairIDs, nPairs)
		for k := sc.pairsFrom; k < sc.pairsTo; k++ {
			dst.pairToks = append(dst.pairToks, intern(src.pairToks[k]))
			dst.pairIDs = append(dst.pairIDs, src.pairIDs[k])
		}
		codesFrom := len(dst.dictCodes)
		dst.dictCodes = append(dst.dictCodes, src.dictCodes[sc.codesFrom:sc.codesTo]...)
		dst.cols = append(dst.cols, smallColumn{
			kind:      smallColDict,
			col:       sc.col,
			length:    sc.length,
			rawBytes:  sc.rawBytes,
			pairsFrom: pairsFrom,
			pairsTo:   len(dst.pairToks),
			codesFrom: codesFrom,
			codesTo:   len(dst.dictCodes),
			entries:   sc.entries,
		})
	case smallColFlat:
		pairsFrom := len(dst.pairToks)
		nPairs := sc.pairsTo - sc.pairsFrom
		dst.pairToks = slices.Grow(dst.pairToks, nPairs)
		dst.pairIDs = slices.Grow(dst.pairIDs, nPairs)
		for k := sc.pairsFrom; k < sc.pairsTo; k++ {
			dst.pairToks = append(dst.pairToks, intern(src.pairToks[k]))
			dst.pairIDs = append(dst.pairIDs, src.pairIDs[k])
		}
		dst.cols = append(dst.cols, smallColumn{
			kind:      smallColFlat,
			col:       sc.col,
			length:    sc.length,
			rawBytes:  sc.rawBytes,
			pairsFrom: pairsFrom,
			pairsTo:   len(dst.pairToks),
		})
	}
	dst.textBytes += int(sc.length)
	dst.rawBytes += sc.rawBytes
}

func (w *Writer) allRowsSlice() []uint32 {
	sm := &w.small
	if len(sm.allRowsIDs) < w.blockRows {
		sm.allRowsIDs = make([]uint32, w.blockRows)
		for i := range sm.allRowsIDs {
			sm.allRowsIDs[i] = uint32(i)
		}
	}

	return sm.allRowsIDs[:w.blockRows]
}

// buildSmallIndex builds the block's shared small-column WordIndex within
// budget bytes, reusing w.ix scratch buffers (called after large column
// indexes on w have finished, or on w concurrently with worker columnIndex
// calls in writeColumnsParallel).
func (w *Writer) buildSmallIndex(budget int) []byte {
	sm := &w.small
	numWords := len(sm.wordSet.keys)
	if len(sm.cols) == 0 || budget < indexTrailer || numWords == 0 {
		return nil
	}
	rows := w.blockRows

	// Phase A: compute per-word upperRows (union bound), rawOcc (unclamped
	// occurrences across columns), maxColRows (lower bound = max single-column
	// count), and colFlags (seen / multiCol / allRows).
	upperRows := grow(sm.upperRows, numWords)
	rawOcc := grow(sm.rawOcc, numWords)
	maxColRows := grow(sm.maxColRows, numWords)
	colFlags := grow(sm.colFlags, numWords)
	colRows := grow(sm.colRows, numWords)
	clear(upperRows)
	clear(rawOcc)
	clear(maxColRows)
	clear(colFlags)
	clear(colRows)
	touched := sm.touched[:0]

	recordColWord := func(tok, cnt uint32) {
		if cnt == 0 {
			return
		}
		f := colFlags[tok]
		if f&smallFlagSeen != 0 {
			f |= smallFlagMulti
		} else {
			f |= smallFlagSeen
		}
		if cnt >= uint32(rows) {
			f |= smallFlagAllRows
		}
		colFlags[tok] = f
		rawOcc[tok] += cnt
		if u := upperRows[tok] + cnt; u >= uint32(rows) {
			upperRows[tok] = uint32(rows)
		} else {
			upperRows[tok] = u
		}
		if cnt > maxColRows[tok] {
			maxColRows[tok] = cnt
		}
	}

	for ci := range sm.cols {
		sc := &sm.cols[ci]
		switch sc.kind {
		case smallColConst:
			cnt := uint32(sc.col.Count)
			for _, tok := range sm.constToks[sc.pairsFrom:sc.pairsTo] {
				recordColWord(tok, cnt)
			}
		case smallColDict:
			if sc.pairsFrom == sc.pairsTo {
				continue
			}
			eRows := grow(sm.entryRows, sc.entries)
			clear(eRows)
			for _, code := range sm.dictCodes[sc.codesFrom:sc.codesTo] {
				eRows[code]++
			}
			sm.entryRows = eRows
			for k := sc.pairsFrom; k < sc.pairsTo; k++ {
				tok := sm.pairToks[k]
				if colRows[tok] == 0 {
					touched = append(touched, tok)
				}
				colRows[tok] += eRows[sm.pairIDs[k]]
			}
			for _, tok := range touched {
				recordColWord(tok, colRows[tok])
				colRows[tok] = 0
			}
			touched = touched[:0]
		case smallColFlat:
			if sc.pairsFrom == sc.pairsTo {
				continue
			}
			for k := sc.pairsFrom; k < sc.pairsTo; k++ {
				tok := sm.pairToks[k]
				if colRows[tok] == 0 {
					touched = append(touched, tok)
				}
				colRows[tok]++
			}
			for _, tok := range touched {
				recordColWord(tok, colRows[tok])
				colRows[tok] = 0
			}
			touched = touched[:0]
		}
	}
	sm.upperRows, sm.rawOcc, sm.maxColRows, sm.colFlags, sm.colRows, sm.touched =
		upperRows, rawOcc, maxColRows, colFlags, colRows, touched

	// Phase B: prune words that cannot possibly make the top budget/leastWordBytes
	// using maxColRows (guaranteed <= trueRows) vs upperRows (guaranteed >= trueRows).
	most := budget / leastWordBytes
	cutoff := uint32(1)
	if numWords > most {
		counts := grow(w.ix.rowCounts, rows+1)
		clear(counts)
		for _, r := range maxColRows {
			counts[min(int(r), rows)]++
		}
		w.ix.rowCounts = counts
		n := 0
		for r := len(counts) - 1; r > 0; r-- {
			if n += int(counts[r]); n >= most {
				cutoff = uint32(r)

				break
			}
		}
	}

	const skipCand = ^uint32(0)
	candOf := grow(sm.candOf, numWords)
	candWord := sm.candWord[:0]
	for tok := range numWords {
		if upperRows[tok] >= cutoff && upperRows[tok] > 0 {
			candOf[tok] = uint32(len(candWord))
			candWord = append(candWord, uint32(tok))
		} else {
			candOf[tok] = skipCand
		}
	}
	sm.candOf, sm.candWord = candOf, candWord
	if len(candWord) == 0 {
		return nil
	}

	// Assign each non-allRows candidate either a compact uint16 posting slice
	// (when rawOcc <= bitmapThresh) or a reusable blockRows-bit bitmap (when
	// multi-col and rawOcc > bitmapThresh, bounding peak memory to rows/8 bytes).
	bmWords := vec.BitmapWords(rows)
	bitmapThresh := uint32(max(rows/8, 64))
	numCands := len(candWord)
	candBitmapIdx := grow(sm.candBitmapIdx, numCands)
	candPostAt := grow(sm.candPostAt, numCands)
	candPostNext := grow(sm.candPostNext, numCands)
	numBitmaps := 0
	totalSliceSlots := uint32(0)
	for cid, tok := range candWord {
		f := colFlags[tok]
		if f&smallFlagAllRows != 0 {
			candBitmapIdx[cid] = -2 // sentinel: allRows
			candPostAt[cid] = 0
			candPostNext[cid] = 0

			continue
		}
		if f&smallFlagMulti != 0 && rawOcc[tok] > bitmapThresh {
			candBitmapIdx[cid] = int32(numBitmaps)
			numBitmaps++
			candPostAt[cid] = 0
			candPostNext[cid] = 0

			continue
		}
		candBitmapIdx[cid] = -1
		candPostAt[cid] = totalSliceSlots
		candPostNext[cid] = totalSliceSlots
		totalSliceSlots += rawOcc[tok]
	}
	candBitmaps := grow(sm.candBitmaps, numBitmaps*bmWords)
	if numBitmaps > 0 {
		clear(candBitmaps)
	}
	candPostings := grow(sm.candPostings, int(totalSliceSlots))
	sm.candBitmapIdx, sm.candPostAt, sm.candPostNext, sm.candBitmaps, sm.candPostings =
		candBitmapIdx, candPostAt, candPostNext, candBitmaps, candPostings

	// Phase C: scatter row IDs for surviving non-allRows candidates.
	addRow := func(cid uint32, row uint16) {
		bi := candBitmapIdx[cid]
		if bi == -1 {
			pos := candPostNext[cid]
			candPostings[pos] = row
			candPostNext[cid] = pos + 1
		} else if bi >= 0 {
			candBitmaps[int(bi)*bmWords+int(row>>6)] |= 1 << (row & 63)
		}
	}

	for ci := range sm.cols {
		sc := &sm.cols[ci]
		switch sc.kind {
		case smallColConst:
			if !sc.col.Sparse {
				// Every token in a dense const column already has smallFlagAllRows.
				continue
			}
			for _, tok := range sm.constToks[sc.pairsFrom:sc.pairsTo] {
				cid := candOf[tok]
				if cid == skipCand {
					continue
				}
				bi := candBitmapIdx[cid]
				if bi == -2 {
					continue
				}
				rowIDs := sc.col.RowIDs[:sc.col.Count]
				if bi == -1 {
					pos := candPostNext[cid]
					dst := candPostings[pos : pos+uint32(len(rowIDs))]
					for i, r := range rowIDs {
						dst[i] = uint16(r)
					}
					candPostNext[cid] = pos + uint32(len(rowIDs))
				} else {
					bm := candBitmaps[int(bi)*bmWords : (int(bi)+1)*bmWords]
					for _, r := range rowIDs {
						bm[r>>6] |= 1 << (r & 63)
					}
				}
			}
		case smallColDict:
			if sc.pairsFrom == sc.pairsTo {
				continue
			}
			// Build a compact entry -> active candidate IDs table; skip scanning
			// dictCodes entirely if no entry holds an active non-allRows candidate.
			head := grow(sm.dictEntryHead, sc.entries+1)
			clear(head)
			anyActive := false
			for k := sc.pairsFrom; k < sc.pairsTo; k++ {
				cid := candOf[sm.pairToks[k]]
				if cid == skipCand || candBitmapIdx[cid] == -2 {
					continue
				}
				head[int(sm.pairIDs[k])+1]++
				anyActive = true
			}
			if !anyActive {
				sm.dictEntryHead = head

				continue
			}
			for e := range sc.entries {
				head[e+1] += head[e]
			}
			fill := grow(sm.dictEntryFill, sc.entries)
			copy(fill, head[:sc.entries])
			eToks := grow(sm.dictEntryToks, int(head[sc.entries]))
			for k := sc.pairsFrom; k < sc.pairsTo; k++ {
				cid := candOf[sm.pairToks[k]]
				if cid == skipCand || candBitmapIdx[cid] == -2 {
					continue
				}
				e := sm.pairIDs[k]
				eToks[fill[e]] = cid
				fill[e]++
			}
			sm.dictEntryHead, sm.dictEntryFill, sm.dictEntryToks = head, fill, eToks
			codes := sm.dictCodes[sc.codesFrom:sc.codesTo]
			if !sc.col.Sparse {
				for i, e := range codes {
					a, b := head[e], head[e+1]
					if a == b {
						continue
					}
					r := uint16(i)
					for _, cid := range eToks[a:b] {
						addRow(cid, r)
					}
				}
			} else {
				rowIDs := sc.col.RowIDs[:sc.col.Count]
				for i, e := range codes {
					a, b := head[e], head[e+1]
					if a == b {
						continue
					}
					r := uint16(rowIDs[i])
					for _, cid := range eToks[a:b] {
						addRow(cid, r)
					}
				}
			}
		case smallColFlat:
			for k := sc.pairsFrom; k < sc.pairsTo; k++ {
				cid := candOf[sm.pairToks[k]]
				if cid == skipCand || candBitmapIdx[cid] == -2 {
					continue
				}
				addRow(cid, sm.pairIDs[k])
			}
		}
	}

	// Phase D: deduplicate multi-column candidates, materialize final postings
	// into w.ix.postings, and run the standard WordIndex budget search and
	// encoding pipeline.
	ix := &w.ix
	ix.words = append(ix.words[:0], sm.words...)
	ix.reps = sm.wordSet.appendReps(ix.reps[:0])
	tokens := grow(ix.tokens, numWords)
	clear(tokens)
	ix.tokens = tokens
	ix.postings = ix.postings[:0]

	dedupBits := vec.Bitmap(grow(sm.dedupBits, bmWords))
	sm.dedupBits = dedupBits

	order := ix.order[:0]
	ix.encoded = ix.encoded[:0]
	for cid, tok := range candWord {
		r := &ix.reps[tok]
		if r.unlisted || r.n == 0 {
			continue
		}
		bi := candBitmapIdx[cid]
		var ids []uint32
		at := uint32(len(ix.postings))
		isAll := false
		switch {
		case bi == -2:
			isAll = true
			ids = w.allRowsSlice()
		case bi >= 0:
			bm := vec.Bitmap(candBitmaps[int(bi)*bmWords : (int(bi)+1)*bmWords])
			cnt := bm.Count()
			if cnt == 0 {
				continue
			}
			if cnt == rows {
				isAll = true
				ids = w.allRowsSlice()
			} else {
				ix.postings = bm.AppendSet(ix.postings)
				ids = ix.postings[at:]
			}
		default:
			raw := candPostings[candPostAt[cid]:candPostNext[cid]]
			if len(raw) == 0 {
				continue
			}
			if colFlags[tok]&smallFlagMulti == 0 {
				// Single-column word: already strictly ascending and duplicate-free.
				ix.postings = slices.Grow(ix.postings, len(raw))
				for _, rv := range raw {
					ix.postings = append(ix.postings, uint32(rv))
				}
				ids = ix.postings[at:]
			} else if len(raw) >= 256 {
				clear(dedupBits)
				for _, rv := range raw {
					dedupBits[rv>>6] |= 1 << (rv & 63)
				}
				cnt := dedupBits.Count()
				if cnt == rows {
					isAll = true
					ids = w.allRowsSlice()
				} else {
					ix.postings = dedupBits.AppendSet(ix.postings)
					ids = ix.postings[at:]
				}
			} else {
				slices.Sort(raw)
				prev := ^uint16(0)
				for _, rv := range raw {
					if rv == prev {
						continue
					}
					prev = rv
					ix.postings = append(ix.postings, uint32(rv))
				}
				ids = ix.postings[at:]
				if len(ids) == rows {
					ix.postings = ix.postings[:at]
					isAll = true
					ids = w.allRowsSlice()
				}
			}
		}
		form, size := listForm(ids, rows)
		if int(size) > maxListBytes {
			if !isAll {
				ix.postings = ix.postings[:at]
			}

			continue
		}
		t := &tokens[tok]
		t.rows = uint32(len(ids))
		t.form = form
		t.size = size
		t.bytes = r.n
		t.hasDigit = wordHasDigit(ix.words[r.at : r.at+uint32(r.n)])
		if isAll {
			t.at = allRowsPostings
			t.n = uint32(rows)
		} else {
			t.at = at
			t.n = uint32(len(ids))
		}
		order = append(order, int32(tok))
	}
	if len(order) == 0 {
		return nil
	}
	ix.order = w.mostRowsFirst(order)
	for _, i := range ix.order {
		if r := &ix.reps[i]; r.n > 8 {
			r.next = headOf(ix.words[r.at+8 : r.at+uint32(r.n)])
		}
	}
	w.initOrderSort()
	defer func() { w.ix.sortedReady = false }()

	scol := indexColumn{
		values:      rows,
		keysFrom:    0,
		keysTo:      numWords,
		overflow:    sm.wordSet.overflow,
		hasOverflow: sm.wordSet.hasOverflow,
	}
	if sm.scale <= 0 {
		sm.scale = 1
	}
	kept, scale := w.searchLists(budget, 0, float64(sm.scale), &ix.tail, func(keep int) ([]byte, int, bool) {
		index, lists := w.encodeIndex(&scol, ix.order[:keep], rows)

		return index, lists, true
	})
	if kept > 0 {
		sm.scale = float32(scale)
	}
	out := ix.tail[:0]
	finalKeep := 0
	if kept > 0 {
		out, finalKeep = ix.tail, kept
	}
	if kept > 0 && !w.fastWordIndex {
		mostGroups := rows/4 + 1
		if index, lists, ok := w.encodeGroups(&scol, ix.order[:kept], mostGroups); ok && len(index) <= len(out) {
			g := &ix.groups
			g.tail = append(g.tail[:0], index...)
			gScale := 1.0
			if p := w.priced(kept); p > 0 {
				gScale = float64(lists) / float64(p)
			}
			more, _ := w.searchLists(budget, kept, gScale, &g.tail, func(keep int) ([]byte, int, bool) {
				return w.encodeGroups(&scol, ix.order[:keep], mostGroups)
			})
			if more == 0 {
				more = kept
			}
			if more > kept || len(g.tail) < len(out) {
				out, finalKeep = g.tail, more
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	hasUnlisted := scol.hasOverflow || finalKeep < numWords
	if hasUnlisted {
		out, _ = w.fillUnlistedSummary(&scol, out, ix.order[:finalKeep], budget)
	}

	return out
}
