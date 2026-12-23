package part

import (
	"math/bits"

	"github.com/cespare/xxhash/v2"
)

const (
	// maxSketchBytes caps the 2-bit saturating Count-Min sketch at 4 MiB
	// (16,777,216 2-bit counters).
	maxSketchBytes = 4 << 20
	minSketchBytes = 4 << 10
	// maxSrcBloomBytes caps the merge-time register-blocked Bloom filter over
	// existing source dictionaries at 4 MiB.
	maxSrcBloomBytes = 4 << 20
	minSrcBloomBytes = 4 << 10
)

// heavySketch is a bounded 2-bit saturating 2-hash Count-Min sketch with
// conservative updates. Every value added at least twice is guaranteed to
// report atLeast2 == true (100% recall for count >= 2).
type heavySketch struct {
	words []uint64
	mask  uint32
}

// sketchBytesFor returns the power-of-two byte size (within [4 KiB, 4 MiB])
// for a 2-bit Count-Min sketch sized for values occurrences.
func sketchBytesFor(values uint64) int {
	// Target 8 counters per value (2 bytes per value) capped at maxSketchBytes.
	wantBytes := values * 2
	if wantBytes <= minSketchBytes {
		return minSketchBytes
	}
	if wantBytes >= maxSketchBytes {
		return maxSketchBytes
	}
	// Round up to next power of two.
	p := uint64(1) << bits.Len64(wantBytes-1)

	return int(min(p, maxSketchBytes))
}

// reset prepares s for values occurrences, returning its allocated byte size.
func (s *heavySketch) reset(values uint64) int {
	nBytes := sketchBytesFor(values)
	nWords := nBytes / 8
	if cap(s.words) < nWords {
		s.words = make([]uint64, nWords)
	} else {
		s.words = s.words[:nWords]
		clear(s.words)
	}
	s.mask = uint32(nWords*32 - 1)

	return nBytes
}

func (s *heavySketch) add(val []byte) {
	h := xxhash.Sum64(val)
	s.addHash(h)
}

func (s *heavySketch) addHash(h uint64) {
	i1 := uint32(h) & s.mask
	i2 := uint32(h>>32) & s.mask
	sh1 := (i1 & 31) * 2
	sh2 := (i2 & 31) * 2
	w1 := s.words[i1>>5]
	w2 := s.words[i2>>5]
	c1 := (w1 >> sh1) & 3
	c2 := (w2 >> sh2) & 3
	m := min(c1, c2)
	if m >= 3 {
		return
	}
	next := m + 1
	if c1 == m {
		s.words[i1>>5] = (w1 &^ (uint64(3) << sh1)) | (next << sh1)
		if i1>>5 == i2>>5 {
			w2 = s.words[i2>>5]
		}
	}
	if c2 == m && i2 != i1 {
		s.words[i2>>5] = (w2 &^ (uint64(3) << sh2)) | (next << sh2)
	}
}

// addAtLeast2 marks val as having occurred at least twice in one hash call
// (used for block-dictionary entries whose in-block count is already >= 2).
func (s *heavySketch) addAtLeast2(val []byte) {
	h := xxhash.Sum64(val)
	i1 := uint32(h) & s.mask
	i2 := uint32(h>>32) & s.mask
	sh1 := (i1 & 31) * 2
	sh2 := (i2 & 31) * 2
	if ((s.words[i1>>5] >> sh1) & 3) < 2 {
		s.words[i1>>5] = (s.words[i1>>5] &^ (uint64(3) << sh1)) | (uint64(2) << sh1)
	}
	if ((s.words[i2>>5] >> sh2) & 3) < 2 {
		s.words[i2>>5] = (s.words[i2>>5] &^ (uint64(3) << sh2)) | (uint64(2) << sh2)
	}
}

func (s *heavySketch) atLeast2(val []byte) bool {
	h := xxhash.Sum64(val)
	i1 := uint32(h) & s.mask
	i2 := uint32(h>>32) & s.mask
	c1 := (s.words[i1>>5] >> ((i1 & 31) * 2)) & 3
	if c1 < 2 {
		return false
	}
	c2 := (s.words[i2>>5] >> ((i2 & 31) * 2)) & 3

	return c2 >= 2
}

// srcBloom is a 64-bit register-blocked 3-hash Bloom filter (~16 bits/entry,
// <= 4 MiB) over strings held in existing source part dictionaries during a
// merge. It rejects ~99.3% of singleton residuals in a single memory access
// while guaranteeing zero false negatives for cross-part dictionary promotion.
type srcBloom struct {
	words []uint64
	mask  uint32
}

func srcBloomBytesFor(entries int) int {
	if entries <= 0 {
		return 0
	}
	wantBytes := uint64(entries) * 2
	if wantBytes <= minSrcBloomBytes {
		return minSrcBloomBytes
	}
	if wantBytes >= maxSrcBloomBytes {
		return maxSrcBloomBytes
	}
	p := uint64(1) << bits.Len64(wantBytes-1)

	return int(min(p, maxSrcBloomBytes))
}

func (b *srcBloom) reset(entries int) int {
	nBytes := srcBloomBytesFor(entries)
	if nBytes == 0 {
		b.words = b.words[:0]
		b.mask = 0

		return 0
	}
	nWords := nBytes / 8
	if cap(b.words) < nWords {
		b.words = make([]uint64, nWords)
	} else {
		b.words = b.words[:nWords]
		clear(b.words)
	}
	b.mask = uint32(nWords - 1)

	return nBytes
}

func (b *srcBloom) active() bool { return len(b.words) > 0 }

func (b *srcBloom) add(val []byte) {
	if len(b.words) == 0 {
		return
	}
	h := xxhash.Sum64(val)
	w := uint32(h) & b.mask
	pat := uint64(1)<<(uint(h>>32)&63) | uint64(1)<<(uint(h>>38)&63) | uint64(1)<<(uint(h>>44)&63)
	b.words[w] |= pat
}

func (b *srcBloom) mayContain(val []byte) bool {
	if len(b.words) == 0 {
		return false
	}
	h := xxhash.Sum64(val)
	w := uint32(h) & b.mask
	pat := uint64(1)<<(uint(h>>32)&63) | uint64(1)<<(uint(h>>38)&63) | uint64(1)<<(uint(h>>44)&63)

	return b.words[w]&pat == pat
}
