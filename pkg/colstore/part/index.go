package part

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A large text column of a block, one whose text is paged and that gets a
// token filter of its own, ends in an index of its words: an exact list of
// the values that hold each word in at least T rows, and the number of
// those rows. Lists range over rows in a flat chunk and over entries in a
// dictionary chunk. The index follows the chunk's sections, and the column's
// statistics hold its total bytes and (under CompatIndexDirLen) its trailing
// directory bytes:
//
//	lists      when flagIndexSections is clear: one blob, as appendBlob writes
//	           it, of every list end to end in the order of the directory (plus
//	           group codes when groups > 0). When flagIndexSections is set: S
//	           (2..16) independently compressed frequency-ordered blobs (plus a
//	           trailing group-codes blob when groups > 0)
//	words      the words, their folded bytes ascending, in buckets of 16:
//	           the first of a bucket as u8 bytes and those bytes, each other
//	           as u8 bytes it shares with the one before, u8 bytes past them
//	           and those bytes
//	entries    per word: u16 rows - 1; u16 the list's form << 14 | its bytes
//	           (or the single value ID when form == listSingle, taking 0 bytes
//	           in lists)
//	wordSec    only when flagIndexSections is set: ceil(n/2) bytes of packed
//	           4-bit section indices (word 2k in low nibble, 2k+1 in high)
//	buckets    per bucket: u32 where it starts among the words
//	secTable   only when flagIndexSections is set: u8 S followed by M entries
//	           (M = S, or S+1 when groups > 0) of (u32 storedLen, u32 crc32c)
//	groupCounts optional per-group row counts when flagIndexGroupCounts is set
//	           (groups * u16 when universe <= 65535, else groups * u32)
//	summary    optional UnlistedSummary when flagIndexSummary is set (80 bytes
//	           base; 120 bytes when flagIndexSummaryExt is also set; 1200 bytes
//	           when flagIndexSummaryV2 is also set)
//	trailer    u32 words, u32 bytes of the lists region, u32 bytes of the
//	           words, u32 values the lists range over, u32 flags | groups of
//	           rows that they range over in their place, or 0 (groups.go), u32
//	           CRC32C of the lists blob (or secTable when flagIndexSections),
//	           u32 CRC32C of the directory region up to trailer[24]
//
// A word is a token as AppendFolded gives its bytes. Words that share a token
// hash get lists of their own; only a word of more than 255 folded bytes gets
// no list. Its text is searched, and it is recorded in the summary so prefix
// queries still know whether unlisted words may match. The chunk's checksum
// covers what comes before the index, which keeps two: a count of a word's rows
// reads the directory alone.
const (
	indexTrailer            = 28
	unlistedSummarySize     = 80
	unlistedSummaryExtSize  = 40
	unlistedSummaryFullSize = unlistedSummarySize + unlistedSummaryExtSize
	// unlistedSummaryV2Size holds the non-hex UnlistedSummary v2 extension:
	// 6 structural masks + prefix2 (56B), 1024-bit prefix3/prefix4/suffix3/suffix4
	// 2-hash blooms (512B), and 4096-bit 3-gram bloom (512B) = 1080 bytes.
	unlistedSummaryV2Size  = 1080
	unlistedSummaryV2Total = unlistedSummaryFullSize + unlistedSummaryV2Size
	// High bits of the groups word in the index trailer record whether the
	// directory lists every distinct word of the column, carries an
	// UnlistedSummary of omitted words (with optional lastChar + 3-gram bloom
	// extension and optional v2 non-hex high-selectivity extension), or splits
	// lists into independently compressed mini-sections. Older parts leave
	// these bits clear.
	flagIndexComplete    uint32 = 1 << 31
	flagIndexSummary     uint32 = 1 << 30
	flagIndexSections    uint32 = 1 << 29
	flagIndexSummaryExt  uint32 = 1 << 28
	flagIndexSummaryV2   uint32 = 1 << 27
	flagIndexGroupCounts uint32 = 1 << 26
	indexGroupsMask      uint32 = 1<<26 - 1
	// maxListSections caps the number of independently compressed posting-list
	// mini-sections (4-bit nibble per word -> 0..15).
	maxListSections = 16
	// listSectionMinRaw is the minimum total uncompressed bytes of posting
	// lists before partitioning into frequency-ordered mini-sections.
	listSectionMinRaw = 8 << 10
	// listSectionTargetRaw is the target uncompressed size per mini-section.
	listSectionTargetRaw = 4 << 10
	// aheadFullIndexListsMax is the maximum compressed lists length for which
	// UseLists/UseBoth/AheadSearch advise the full index in one I/O; larger
	// (multi-section) indexes advise only the directory first so unused
	// sections are skipped on cold disk and S3.
	aheadFullIndexListsMax = listSectionMinRaw
	// wordEntry is the fixed bytes of a word in the directory, wordBucket
	// the words of a bucket, and maxWordBytes the longest word listed.
	wordEntry    = 4
	wordBucket   = 16
	maxWordBytes = 255
	// leastWordBytes bounds the words that a budget prices, at about what a
	// word takes with its list and its place in the directory. Fewer let in
	// the words of a single row, every distinct token of a block of
	// identifiers, which each try of the budget then sorts and encodes.
	leastWordBytes = 12
	// The forms of a list of n values among u.
	listBitmap = 0 // a bit for each of the u values
	listRuns   = 1 // uvarint runs, then per run the gap before it and its length - 1
	listEF     = 2 // uvarint n, then Elias-Fano: low bits, then high bits in unary
	listSingle = 3 // single value in the low 14 bits of the directory entry; 0 bytes in lists
	// indexShare is the part of a block's encoded bytes that the lists and
	// directories of its indexed columns take at most, one in this many. A
	// word without a list costs a whole chunk of text, so even one of one
	// row is worth its bytes: T falls as low as the share lets it. At one
	// in 16 the ten stores measured take 3.1% to 6.0% more than without
	// indexes; a larger share lists more words in larger stores and slows
	// AND searches, which decompress a block's lists whole.
	indexShare = 16
	// indexTries bounds the encodings of the lists of a column that the
	// search for the most words within its budget makes. fastIndexTries caps
	// tries for intermediate interleaved blocks that a later merge will re-encode.
	indexTries     = 6
	fastIndexTries = 3
	// maxListBytes bounds the bytes of one list, which the directory holds
	// in 14 bits: a bitmap of 65,536 values takes 8,192.
	maxListBytes = 1<<14 - 1
)

// summaryBytesForFlags returns the serialized UnlistedSummary byte size for
// the trailer flags word.
func summaryBytesForFlags(flags uint32) int {
	if flags&flagIndexSummary == 0 {
		return 0
	}
	if flags&flagIndexSummaryV2 != 0 {
		return unlistedSummaryV2Total
	}
	if flags&flagIndexSummaryExt != 0 {
		return unlistedSummaryFullSize
	}

	return unlistedSummarySize
}

// groupCountsBytesForFlags returns the serialized per-group row-count array
// byte size in a WordIndex directory for (flags, groups, universe).
func groupCountsBytesForFlags(flags uint32, groups, universe int) int {
	if flags&flagIndexGroupCounts == 0 || groups <= 0 {
		return 0
	}
	if universe <= math.MaxUint16 {
		return groups * 2
	}

	return groups * 4
}

// dirTailBytesForFlags returns the trailing bytes after buckets/secTable in a
// WordIndex directory: optional groupCounts + optional summary + trailer.
func dirTailBytesForFlags(flags uint32, groups, universe int) int {
	return groupCountsBytesForFlags(flags, groups, universe) + summaryBytesForFlags(flags) + indexTrailer
}

// hexCharMask covers ASCII '0'..'9' (bits 0..9) and 'a'..'f' (bits 10..15).
const hexCharMask uint64 = (1 << 16) - 1

// UnlistedSummary summarizes the words a column's WordIndex omitted for budget
// or length over 255 bytes. The base 80 bytes cover length, first three byte
// positions, character set, and 2..4-byte prefixes; the 40-byte extension
// (flagIndexSummaryExt) adds last-byte and 256-bit 3-gram bloom filters; the
// optional 1080-byte v2 extension (flagIndexSummaryV2) summarizes only omitted
// words containing at least one byte outside [0-9a-f] with 1024-bit 2-hash
// prefix/suffix blooms and a 4096-bit 3-gram bloom so high-cardinality hex IDs
// cannot saturate pattern settlement.
// MayMatch* methods never return false for a pattern matching an omitted word.
type UnlistedSummary struct {
	lenMask  uint64
	pos0     uint64
	pos1     uint64
	pos2     uint64
	anyChar  uint64
	prefix2  uint64
	prefix3  [2]uint64
	prefix4  [2]uint64
	lastChar uint64
	trigram3 [4]uint64

	hasV2      bool
	saturated  bool
	nhLenMask  uint64
	nhPos0     uint64
	nhPos1     uint64
	nhPos2     uint64
	nhLastChar uint64
	nhAnyChar  uint64
	nhPrefix2  uint64
	nhPrefix3  [16]uint64
	nhPrefix4  [16]uint64
	nhSuffix3  [16]uint64
	nhSuffix4  [16]uint64
	nhTrigram3 [64]uint64
}

func (s *UnlistedSummary) hasNonHex() bool {
	return !s.saturated && s.hasV2 && s.nhLenMask != 0
}

// v1Crowded reports whether the legacy 256-bit 3-gram or 128-bit prefix3/4
// bloom filters are at least 25% saturated, where the v2 non-hex extension
// meaningfully reduces false-positive text scans.
func (s *UnlistedSummary) v1Crowded() bool {
	triBits := bits.OnesCount64(s.trigram3[0]) + bits.OnesCount64(s.trigram3[1]) +
		bits.OnesCount64(s.trigram3[2]) + bits.OnesCount64(s.trigram3[3])
	if triBits >= 64 {
		return true
	}
	if bits.OnesCount64(s.prefix3[0])+bits.OnesCount64(s.prefix3[1]) >= 32 {
		return true
	}

	return bits.OnesCount64(s.prefix4[0])+bits.OnesCount64(s.prefix4[1]) >= 32
}

func bloomSet1024(bits *[16]uint64, v uint64) {
	b1 := ((v * 0x9e3779b97f4a7c15) >> 32) & 1023
	bits[b1>>6] |= uint64(1) << (b1 & 63)
	b2 := (((v ^ (v >> 13)) * 0xbf58476d1ce4e5b9) >> 32) & 1023
	bits[b2>>6] |= uint64(1) << (b2 & 63)
}

func bloomHas1024(bits *[16]uint64, v uint64) bool {
	b1 := ((v * 0x9e3779b97f4a7c15) >> 32) & 1023
	if bits[b1>>6]&(uint64(1)<<(b1&63)) == 0 {
		return false
	}
	b2 := (((v ^ (v >> 13)) * 0xbf58476d1ce4e5b9) >> 32) & 1023

	return bits[b2>>6]&(uint64(1)<<(b2&63)) != 0
}

func (s *UnlistedSummary) addNonHex(word []byte, wordChars uint64) {
	n := len(word)
	s.hasV2 = true
	s.nhLenMask |= 1 << uint(min(n-1, 63))
	s.nhPos0 |= summaryCharMask[word[0]]
	s.nhLastChar |= summaryCharMask[word[n-1]]
	s.nhAnyChar |= wordChars
	if n >= 2 {
		s.nhPos1 |= summaryCharMask[word[1]]
		s.nhPrefix2 |= 1 << summaryPrefix2Bit(word)
	}
	if n >= 3 {
		s.nhPos2 |= summaryCharMask[word[2]]
		p3 := uint64(word[0]) | uint64(word[1])<<8 | uint64(word[2])<<16
		bloomSet1024(&s.nhPrefix3, p3)
		s3 := uint64(word[n-3]) | uint64(word[n-2])<<8 | uint64(word[n-1])<<16
		bloomSet1024(&s.nhSuffix3, s3)
		v := uint64(word[0]) | uint64(word[1])<<8
		for i := 2; i < n; i++ {
			v = (v | uint64(word[i])<<16) & 0xffffff
			b := ((v * 0x9e3779b97f4a7c15) >> 32) & 4095
			s.nhTrigram3[b>>6] |= uint64(1) << (b & 63)
			v >>= 8
		}
	}
	if n >= 4 {
		p4 := uint64(word[0]) | uint64(word[1])<<8 | uint64(word[2])<<16 | uint64(word[3])<<24
		bloomSet1024(&s.nhPrefix4, p4)
		s4 := uint64(word[n-4]) | uint64(word[n-3])<<8 | uint64(word[n-2])<<16 | uint64(word[n-1])<<24
		bloomSet1024(&s.nhSuffix4, s4)
	}
}

// Add records a folded word in the summary.
func (s *UnlistedSummary) Add(word []byte) {
	n := len(word)
	if n == 0 || s.saturated {
		return
	}
	s.lenMask |= 1 << uint(min(n-1, 63))
	s.pos0 |= summaryCharMask[word[0]]
	s.lastChar |= summaryCharMask[word[n-1]]
	if n >= 2 {
		s.pos1 |= summaryCharMask[word[1]]
		s.prefix2 |= 1 << summaryPrefix2Bit(word)
	}
	if n >= 3 {
		s.pos2 |= summaryCharMask[word[2]]
		b := summaryPrefix3Bit(word)
		s.prefix3[b>>6] |= 1 << (b & 63)
	}
	if n >= 4 {
		b := summaryPrefix4Bit(word)
		s.prefix4[b>>6] |= 1 << (b & 63)
	}
	prevLostV2 := !s.hasV2 && s.anyChar&^hexCharMask != 0
	var wordChars uint64
	for _, c := range word {
		wordChars |= summaryCharMask[c]
	}
	s.anyChar |= wordChars
	if n >= 3 {
		v := uint64(word[0]) | uint64(word[1])<<8
		for i := 2; i < n; i++ {
			v = (v | uint64(word[i])<<16) & 0xffffff
			b := (v * 0x9e3779b97f4a7c15) >> 56
			s.trigram3[b>>6] |= uint64(1) << (b & 63)
			v >>= 8
		}
	}
	if !prevLostV2 && wordChars&^hexCharMask != 0 {
		s.addNonHex(word, wordChars)
	}
}

// AddAll saturates the summary so MayMatch* returns true for every pattern.
func (s *UnlistedSummary) AddAll() {
	const all = ^uint64(0)
	s.lenMask = all
	s.pos0 = all
	s.pos1 = all
	s.pos2 = all
	s.anyChar = all
	s.prefix2 = all
	s.prefix3 = [2]uint64{all, all}
	s.prefix4 = [2]uint64{all, all}
	s.lastChar = all
	s.trigram3 = [4]uint64{all, all, all, all}
	s.hasV2 = false
	s.saturated = true
}

// MayMatchPrefix reports whether any unlisted word summarized by s may start
// with the folded bytes of prefix.
func (s *UnlistedSummary) MayMatchPrefix(prefix []byte) bool {
	if len(prefix) == 0 {
		return s.lenMask != 0
	}
	if s.lenMask>>uint(min(len(prefix)-1, 63)) == 0 {
		return false
	}
	if s.pos0&summaryCharBit(prefix[0]) == 0 {
		return false
	}
	if len(prefix) >= 2 {
		if s.pos1&summaryCharMask[prefix[1]] == 0 || s.prefix2&(1<<summaryPrefix2Bit(prefix)) == 0 {
			return false
		}
	}
	if len(prefix) >= 3 {
		if s.pos2&summaryCharMask[prefix[2]] == 0 {
			return false
		}
		b := summaryPrefix3Bit(prefix)
		if s.prefix3[b>>6]&(1<<(b&63)) == 0 {
			return false
		}
	}
	if len(prefix) >= 4 {
		b := summaryPrefix4Bit(prefix)
		if s.prefix4[b>>6]&(1<<(b&63)) == 0 {
			return false
		}
	}
	anyChar := s.anyChar
	nonHex := false
	for _, c := range prefix {
		m := summaryCharMask[c]
		if anyChar&m == 0 {
			return false
		}
		if m&^hexCharMask != 0 {
			nonHex = true
		}
	}
	if nonHex && s.hasV2 && !s.nhMayMatchPrefix(prefix) {
		return false
	}

	return true
}

func (s *UnlistedSummary) put(dst []byte) {
	binary.LittleEndian.PutUint64(dst[0:], s.lenMask)
	binary.LittleEndian.PutUint64(dst[8:], s.pos0)
	binary.LittleEndian.PutUint64(dst[16:], s.pos1)
	binary.LittleEndian.PutUint64(dst[24:], s.pos2)
	binary.LittleEndian.PutUint64(dst[32:], s.anyChar)
	binary.LittleEndian.PutUint64(dst[40:], s.prefix2)
	binary.LittleEndian.PutUint64(dst[48:], s.prefix3[0])
	binary.LittleEndian.PutUint64(dst[56:], s.prefix3[1])
	binary.LittleEndian.PutUint64(dst[64:], s.prefix4[0])
	binary.LittleEndian.PutUint64(dst[72:], s.prefix4[1])
	if len(dst) >= unlistedSummaryFullSize {
		binary.LittleEndian.PutUint64(dst[80:], s.lastChar)
		binary.LittleEndian.PutUint64(dst[88:], s.trigram3[0])
		binary.LittleEndian.PutUint64(dst[96:], s.trigram3[1])
		binary.LittleEndian.PutUint64(dst[104:], s.trigram3[2])
		binary.LittleEndian.PutUint64(dst[112:], s.trigram3[3])
	}
	if len(dst) >= unlistedSummaryV2Total {
		off := unlistedSummaryFullSize
		binary.LittleEndian.PutUint64(dst[off:], s.nhLenMask)
		binary.LittleEndian.PutUint64(dst[off+8:], s.nhPos0)
		binary.LittleEndian.PutUint64(dst[off+16:], s.nhPos1)
		binary.LittleEndian.PutUint64(dst[off+24:], s.nhPos2)
		binary.LittleEndian.PutUint64(dst[off+32:], s.nhLastChar)
		binary.LittleEndian.PutUint64(dst[off+40:], s.nhAnyChar)
		binary.LittleEndian.PutUint64(dst[off+48:], s.nhPrefix2)
		off += 56
		for i := range s.nhPrefix3 {
			binary.LittleEndian.PutUint64(dst[off+i*8:], s.nhPrefix3[i])
		}
		off += len(s.nhPrefix3) * 8
		for i := range s.nhPrefix4 {
			binary.LittleEndian.PutUint64(dst[off+i*8:], s.nhPrefix4[i])
		}
		off += len(s.nhPrefix4) * 8
		for i := range s.nhSuffix3 {
			binary.LittleEndian.PutUint64(dst[off+i*8:], s.nhSuffix3[i])
		}
		off += len(s.nhSuffix3) * 8
		for i := range s.nhSuffix4 {
			binary.LittleEndian.PutUint64(dst[off+i*8:], s.nhSuffix4[i])
		}
		off += len(s.nhSuffix4) * 8
		for i := range s.nhTrigram3 {
			binary.LittleEndian.PutUint64(dst[off+i*8:], s.nhTrigram3[i])
		}
	}
}

func (s *UnlistedSummary) readFrom(src []byte) {
	s.saturated = false
	s.lenMask = binary.LittleEndian.Uint64(src[0:])
	s.pos0 = binary.LittleEndian.Uint64(src[8:])
	s.pos1 = binary.LittleEndian.Uint64(src[16:])
	s.pos2 = binary.LittleEndian.Uint64(src[24:])
	s.anyChar = binary.LittleEndian.Uint64(src[32:])
	s.prefix2 = binary.LittleEndian.Uint64(src[40:])
	s.prefix3[0] = binary.LittleEndian.Uint64(src[48:])
	s.prefix3[1] = binary.LittleEndian.Uint64(src[56:])
	s.prefix4[0] = binary.LittleEndian.Uint64(src[64:])
	s.prefix4[1] = binary.LittleEndian.Uint64(src[72:])
	if len(src) >= unlistedSummaryFullSize {
		s.lastChar = binary.LittleEndian.Uint64(src[80:])
		s.trigram3[0] = binary.LittleEndian.Uint64(src[88:])
		s.trigram3[1] = binary.LittleEndian.Uint64(src[96:])
		s.trigram3[2] = binary.LittleEndian.Uint64(src[104:])
		s.trigram3[3] = binary.LittleEndian.Uint64(src[112:])
	} else {
		const all = ^uint64(0)
		s.lastChar = all
		s.trigram3 = [4]uint64{all, all, all, all}
	}
	if len(src) >= unlistedSummaryV2Total {
		s.hasV2 = true
		off := unlistedSummaryFullSize
		s.nhLenMask = binary.LittleEndian.Uint64(src[off:])
		s.nhPos0 = binary.LittleEndian.Uint64(src[off+8:])
		s.nhPos1 = binary.LittleEndian.Uint64(src[off+16:])
		s.nhPos2 = binary.LittleEndian.Uint64(src[off+24:])
		s.nhLastChar = binary.LittleEndian.Uint64(src[off+32:])
		s.nhAnyChar = binary.LittleEndian.Uint64(src[off+40:])
		s.nhPrefix2 = binary.LittleEndian.Uint64(src[off+48:])
		off += 56
		for i := range s.nhPrefix3 {
			s.nhPrefix3[i] = binary.LittleEndian.Uint64(src[off+i*8:])
		}
		off += len(s.nhPrefix3) * 8
		for i := range s.nhPrefix4 {
			s.nhPrefix4[i] = binary.LittleEndian.Uint64(src[off+i*8:])
		}
		off += len(s.nhPrefix4) * 8
		for i := range s.nhSuffix3 {
			s.nhSuffix3[i] = binary.LittleEndian.Uint64(src[off+i*8:])
		}
		off += len(s.nhSuffix3) * 8
		for i := range s.nhSuffix4 {
			s.nhSuffix4[i] = binary.LittleEndian.Uint64(src[off+i*8:])
		}
		off += len(s.nhSuffix4) * 8
		for i := range s.nhTrigram3 {
			s.nhTrigram3[i] = binary.LittleEndian.Uint64(src[off+i*8:])
		}
	} else {
		s.hasV2 = false
	}
}

func summaryCharBit(c byte) uint64 {
	switch {
	case c >= '0' && c <= '9':
		return 1 << uint(c-'0')
	case c >= 'a' && c <= 'z':
		return 1 << uint(10+c-'a')
	default:
		return 1 << uint(36+int(c)%28)
	}
}

var summaryCharMask = func() [256]uint64 {
	var table [256]uint64
	for c := range 256 {
		table[c] = summaryCharBit(byte(c))
	}

	return table
}()

func summaryPrefix2Bit(w []byte) uint {
	v := uint64(w[0]) | uint64(w[1])<<8

	return uint(((v * 0x9e3779b97f4a7c15) >> 58) & 63)
}

func summaryPrefix3Bit(w []byte) uint {
	v := uint64(w[0]) | uint64(w[1])<<8 | uint64(w[2])<<16

	return uint(((v * 0x9e3779b97f4a7c15) >> 57) & 127)
}

func summaryPrefix4Bit(w []byte) uint {
	v := uint64(binary.LittleEndian.Uint32(w))

	return uint(((v * 0x9e3779b97f4a7c15) >> 57) & 127)
}

// indexColumn is a column of the block being written that gets an index.
type indexColumn struct {
	bm bm25Loc
	// ent numbers its directory entry among the block's; from and to bound
	// its tokens among the writer's pairs, keysFrom and keysTo the words of
	// its distinct tokens among reps.
	ent              int
	from, to         int
	keysFrom, keysTo int
	col              *shred.Column
	dict             bool
	// values is the number of values or entries; entryRows holds the rows
	// of each entry of a dictionary.
	values    int
	entryRows []uint32
	// cutsFrom..cutsTo slice ix.pageCuts for a paged column; rawBytes and
	// pagesStored record the uncompressed and stored size of its pages.
	cutsFrom, cutsTo      int
	rawBytes, pagesStored int
	// overflow holds words excluded before budgeting (>255 folded bytes)
	// for this column.
	overflow    UnlistedSummary
	hasOverflow bool
}

type stagedPageFilter struct {
	ent      int
	from, to int
}

// indexToken is one word of an indexed column while its index is built.
type indexToken struct {
	at, n      uint32
	rows       uint32
	form, size uint16
	// enc is one more than where its list lies in the encoded lists of the
	// column, 0 before its list is encoded.
	enc uint32
	// bytes is the number of bytes of the word; hasDigit marks digit-bearing
	// tokens so equal-row ties admit alphabetic words ahead of hex/numeric IDs.
	bytes    uint8
	hasDigit bool
	repeated bool
}

// wordRep is one distinct word of a column: its folded bytes, at and n in
// the writer's words, head their first eight and, for a priced word, next the
// eight after, and whether it gets no list, as a long word does.
type wordRep struct {
	head     uint64
	next     uint64
	at       uint32
	n        uint8
	unlisted bool
}

// indexBuffers holds what building the indexes of a block reuses.
type indexBuffers struct {
	bmOut []byte
	// pairTokens and pairIDs hold each token of a value of the columns
	// being collected, by its place among the tokens of its column, with
	// the number of its value or entry.
	pairTokens, pairIDs []uint32
	// wordSet holds the tokens of the column being collected with their
	// words, reps the word of each distinct token of the collected columns,
	// and words their bytes, from wordsFrom on for the column being
	// collected; spans bounds the tokens of a value.
	wordSet   wordSet
	reps      []wordRep
	keyHashes []uint64
	pageCuts  []int
	// pageMasks is only grown for columns with > 32 pages; <= 32 pages reuse
	// ix.last in buildPageFilter.
	pageMasks []uint64
	words     []byte
	wordsFrom int
	spans     []uint32
	cols      []indexColumn
	entryRows []uint32
	tokens    []indexToken
	order     []int32
	byWord    []int32
	// rankKeys caches the lexicographically sorted prefix ix.order[:sortedKeep]
	// across budget-search tries and encodeGroups within one column; deltaKeys
	// holds only newly added entries when a later try grows past sortedKeep.
	rankKeys    []rankKey
	deltaKeys   []rankKey
	sortedKeep  int
	sortedReady bool
	buckets     []uint32
	postings    []uint32
	rowIDs      []uint32
	lists       []byte
	// scales holds, by path, the ratio of the stored bytes of the lists over
	// rows of its last block to their prices, where a budget search of the
	// next block starts.
	scales []float32
	// last, values and rowsOf hold per token of a column the last value
	// that holds it, the values that do and, for a dictionary, their rows.
	last, values, rowsOf []uint32
	// encoded holds the lists of the words of a column, each encoded once
	// as a try of the budget first takes it.
	encoded []byte
	// rowCounts counts the words of a column by their rows, and sorted
	// takes them most rows first.
	rowCounts []uint32
	sorted    []int32
	section   []byte
	index     []byte
	tail      []byte
	foldBuf   []byte
	secOf     []uint8
	wordSec   []byte
	listed    vec.Bitmap
	// pageFilter holds one encoded page-mask filter; pageFilterBuf and
	// pageFilterRefs stage all page-mask filters of a block for splicing.
	pageFilter     []byte
	pageFilterBuf  []byte
	pageFilterRefs []stagedPageFilter
	groups         groupBuffers
	// collecting is set while the tokens of a column are kept, as id
	// numbers the value or entry being tokenized; idKind is 1 when ids
	// number values and 2 when they number entries.
	collecting bool
	id         uint32
	idKind     uint8
}

// held returns the bytes that the buffers hold.
func (ix *indexBuffers) held() int {
	n := cap(ix.bmOut) + 4*(cap(ix.pairTokens)+cap(ix.pairIDs)+cap(ix.entryRows)+cap(ix.order)+cap(ix.byWord)+cap(ix.buckets)+
		cap(ix.postings)+cap(ix.rowIDs)+cap(ix.last)+cap(ix.values)+cap(ix.rowsOf)+cap(ix.rowCounts)+cap(ix.sorted)+
		cap(ix.spans)) +
		4*cap(ix.scales) + int(unsafe.Sizeof(indexToken{}))*cap(ix.tokens) +
		int(unsafe.Sizeof(wordRep{}))*cap(ix.reps) + int(unsafe.Sizeof(wordSlot{}))*(cap(ix.wordSet.slots)+cap(ix.wordSet.extra)) +
		8*cap(ix.keyHashes) + 8*cap(ix.pageCuts) + 8*cap(ix.pageMasks) +
		cap(ix.pageFilter) + cap(ix.pageFilterBuf) + int(unsafe.Sizeof(stagedPageFilter{}))*cap(ix.pageFilterRefs) +
		8*cap(ix.wordSet.keys) + 8*cap(ix.wordSet.overflowPrefixes) + 4*cap(ix.wordSet.dirty) + cap(ix.words) +
		int(unsafe.Sizeof(rankKey{}))*(cap(ix.rankKeys)+cap(ix.deltaKeys)) +
		cap(ix.lists) + cap(ix.encoded) + cap(ix.section) + cap(ix.index) + cap(ix.tail) + cap(ix.foldBuf) +
		cap(ix.secOf) + cap(ix.wordSec) +
		8*cap(ix.listed) + int(unsafe.Sizeof(indexColumn{}))*cap(ix.cols)
	g := &ix.groups
	n += 4*(cap(g.valAt)+cap(g.valWords)+cap(g.fill)+cap(g.slots)+cap(g.rep)+cap(g.valGroup)+cap(g.listAt)+cap(g.lists)+cap(g.groupCounts)) +
		2*(cap(g.forms)+cap(g.sizes)) + cap(g.codesBuf) + cap(g.tail)

	return n
}

// collects reports whether the writer keeps the tokens of column c with the
// values that hold them, for an index: a large string or variant column
// whose tokens a filter holds.
func (w *Writer) collects(c *shred.Column) bool {
	return (c.Kind == vec.KindString || c.Kind == vec.KindVariant) && len(c.Data) >= w.pagedFrom &&
		!w.opts.NoTokenFilter && !w.opts.NoWordIndex && !w.wordless && !w.dry
}

// hashTokens adds the tokens of text to the column's set, with their spans
// while the column is collected, and with MinPrefixLen-byte prefix hashes
// otherwise.
func (w *Writer) hashTokens(text []byte) {
	if w.ix.collecting {
		w.hashes, w.ix.spans = tokenfilter.AppendHashesSpans(w.hashes[:0], w.ix.spans[:0], text)
		w.addTokens(text)

		return
	}
	if w.singleToken {
		if len(text) == 0 {
			return
		}
		tokHash, pfxHash, hasPfx := tokenfilter.HashSingleASCIIToken(text)
		w.column.AddOne(tokHash)
		if hasPfx {
			w.column.AddOne(pfxHash)
		}
		if !w.opts.NoNgramFilter {
			w.colNgrams.AddText(text)
		}

		return
	}
	w.hashes = tokenfilter.AppendHashesWithPrefixes(w.hashes[:0], text)
	if !w.opts.NoNgramFilter {
		w.colNgrams.AddText(text)
	}
	w.addTokens(text)
}

// addTokens adds the tokens in w.hashes, those of text, to the column's set
// and, while the column is collected, keeps each with the value it is of.
func (w *Writer) addTokens(text []byte) {
	ix := &w.ix
	if !ix.collecting {
		w.column.Add(w.hashes)

		return
	}
	n := len(ix.pairTokens)
	ix.pairTokens = w.addWords(&ix.wordSet, w.hashes, ix.spans, text, ix.pairTokens)
	added := len(ix.pairTokens) - n
	if added == 0 {
		return
	}
	need := len(ix.pairIDs) + added
	if cap(ix.pairIDs) < need {
		ix.pairIDs = growUint32(ix.pairIDs, need)
	}
	base := len(ix.pairIDs)
	ix.pairIDs = ix.pairIDs[:need]
	id := ix.id
	fill := ix.pairIDs[base:need]
	for i := range fill {
		fill[i] = id
	}
}

// collectWords starts the words of a column that is collected.
func (w *Writer) collectWords() {
	w.ix.wordSet.reset()
	w.ix.wordsFrom = len(w.ix.words)
}

// columnKeys returns the distinct token and prefix hashes of the column being
// written, and finishes populating w.colNgrams from a collected column's
// deduplicated wordSet in a single pass.
func (w *Writer) columnKeys() []uint64 {
	if w.ix.collecting {
		s := &w.ix.wordSet
		w.column.Add(s.keys)
		wantNgrams := !w.opts.NoNgramFilter
		w.addWordDirtySlotKeys(s.slots, s.dirty, wantNgrams)
		if s.extraCount > 0 {
			w.addWordSlotKeys(s.extra, wantNgrams)
		}
		if wantNgrams && w.colNgrams.Overflowed() {
			w.colNgrams.AddCharsFromFolded(w.ix.words[w.ix.wordsFrom:])
		}
		w.column.Add(s.overflowPrefixes)
	}

	return w.column.Keys()
}

func (w *Writer) addWordDirtySlotKeys(slots []wordSlot, dirty []uint32, wantNgrams bool) {
	for _, idx := range dirty {
		sl := &slots[idx]
		if sl.unlisted {
			continue
		}
		if sl.n >= tokenfilter.MinPrefixLen {
			w.column.AddOne(tokenfilter.PrefixHashWord(sl.head))
		}
		if wantNgrams && !w.colNgrams.Overflowed() && sl.n > 0 {
			if sl.n <= 8 && sl.head&asciiHigh == 0 {
				w.colNgrams.AddASCIIWord(sl.head, int(sl.n))
			} else {
				w.colNgrams.AddFoldedToken(w.ix.words[sl.at : sl.at+uint32(sl.n)])
			}
		}
	}
}

func (w *Writer) addWordSlotKeys(slots []wordSlot, wantNgrams bool) {
	for i := range slots {
		sl := &slots[i]
		if sl.hash == 0 || sl.unlisted {
			continue
		}
		if sl.n >= tokenfilter.MinPrefixLen {
			w.column.AddOne(tokenfilter.PrefixHashWord(sl.head))
		}
		if wantNgrams && !w.colNgrams.Overflowed() && sl.n > 0 {
			if sl.n <= 8 && sl.head&asciiHigh == 0 {
				w.colNgrams.AddASCIIWord(sl.head, int(sl.n))
			} else {
				w.colNgrams.AddFoldedToken(w.ix.words[sl.at : sl.at+uint32(sl.n)])
			}
		}
	}
}

// asciiHigh marks the high bit of each of eight bytes.
const asciiHigh = 0x8080808080808080

// word returns the bytes of word i of column c.
func (w *Writer) word(c *indexColumn, i int32) []byte {
	r := w.ix.reps[c.keysFrom+int(i)]

	return w.ix.words[r.at : r.at+uint32(r.n)]
}

// indexed records ent, just finished, as a column of the block that gets an
// index when it is a dictionary or paged flat column that gets a filter of
// its own, and drops its pairs otherwise.
func (w *Writer) indexed(c *shred.Column, from, size int) {
	ix := &w.ix
	ent := &w.ents[len(w.ents)-1]
	dict := ent.enc == encDict
	ok := size >= w.columnBytes &&
		(dict && ix.idKind == 2 || ent.enc == encFlat && (ent.flags&flagPaged != 0 || ent.extFlags&flagBlob != 0) && ix.idKind == 1)
	if !ok {
		ix.pairTokens, ix.pairIDs, ix.words = ix.pairTokens[:from], ix.pairIDs[:from], ix.words[:ix.wordsFrom]

		return
	}
	col := indexColumn{ent: len(w.ents) - 1, from: from, to: len(ix.pairTokens), col: c, dict: dict, values: c.Count,
		keysFrom: len(ix.reps), overflow: ix.wordSet.overflow, hasOverflow: ix.wordSet.hasOverflow}
	ix.reps = ix.wordSet.appendReps(ix.reps)
	ix.keyHashes = append(ix.keyHashes, ix.wordSet.keys...)
	col.keysTo = len(ix.reps)
	if ent.flags&flagPaged != 0 {
		col.cutsFrom = len(ix.pageCuts)
		if dict {
			ix.pageCuts = append(ix.pageCuts, w.dictCuts...)
			col.rawBytes, col.pagesStored = w.dictRaw, w.dictStored
		} else {
			ix.pageCuts = append(ix.pageCuts, w.flatCuts...)
			col.rawBytes, col.pagesStored = w.flatRaw, w.flatStored
		}
		col.cutsTo = len(ix.pageCuts)
	}
	if dict {
		col.values = len(w.dict.order)
		at := len(ix.entryRows)
		for range col.values {
			ix.entryRows = append(ix.entryRows, 0)
		}
		rows := ix.entryRows[at:]
		for _, code := range w.dict.codes {
			rows[w.dict.rank[code]]++
		}
		col.entryRows = rows
	}
	ix.cols = append(ix.cols, col)
}

// buildIndexes builds the WordIndex of each indexed column of the block and
// the shared small-column WordIndex within the block's 1/16 budget, staging
// their directory and list sections for co-located writing behind the filter
// group.
func (w *Writer) buildIndexes() {
	ix := &w.ix
	smallText := 0
	if w.small.rawBytes >= w.pagedFrom && w.small.textBytes > 0 {
		smallText = w.small.textBytes
	}
	if len(ix.cols) == 0 && smallText == 0 {
		return
	}
	text := int64(smallText)
	for _, c := range ix.cols {
		e := &w.ents[c.ent]
		text += int64(e.length) + int64(e.blobLen)
	}
	block, indexed := int64(len(w.block))+int64(w.blockBlobBytes), false
	ix.pageFilterBuf = ix.pageFilterBuf[:0]
	ix.pageFilterRefs = ix.pageFilterRefs[:0]
	for k := len(ix.cols) - 1; k >= 0; k-- {
		c := &ix.cols[k]
		ent := &w.ents[c.ent]
		colBytes := int64(ent.length) + int64(ent.blobLen)
		budget := int((block / indexShare) * colBytes / max(text, 1))
		index, pf := w.columnIndex(c, budget)
		if len(pf) > 0 {
			pfFrom := len(ix.pageFilterBuf)
			ix.pageFilterBuf = append(ix.pageFilterBuf, pf...)
			ix.pageFilterRefs = append(ix.pageFilterRefs, stagedPageFilter{ent: c.ent, from: pfFrom, to: len(ix.pageFilterBuf)})
		}
		if len(index) == 0 {
			continue
		}
		w.stageBlockWordIndex(ent, index)
		indexed = true
	}
	if len(ix.pageFilterRefs) > 0 {
		w.splicePageFilters()
	}
	for i := len(ix.cols) - 1; i >= 0; i-- {
		w.appendBM25(ix.cols[i].bm, ix.bmOut)
	}
	if smallText > 0 {
		smallBudget := int((block / indexShare) * int64(smallText) / max(text, 1))
		if smallIdx := w.buildSmallIndex(smallBudget); len(smallIdx) > 0 {
			w.stageBlockSharedWordIndex(smallIdx)
			indexed = true
		}
	}
	if indexed {
		w.listed++
	}
}

// splicePageFilters inserts staged unlisted-token page-mask filters at the end
// of each paged column's front section in w.block in a single backward pass,
// updating offsets, lengths, front metadata, and checksums.
func (w *Writer) splicePageFilters() {
	ix := &w.ix
	totalPF := 0
	for _, r := range ix.pageFilterRefs {
		totalPF += r.to - r.from
	}
	if totalPF == 0 {
		return
	}
	oldLen := len(w.block)
	w.block = slices.Grow(w.block, totalPF)[:oldLen+totalPF]
	shift := totalPF
	ri := 0
	for i := len(w.ents) - 1; i >= 0; i-- {
		ent := &w.ents[i]
		oldOff := int(ent.off)
		oldLength := int(ent.length)
		if ri < len(ix.pageFilterRefs) && ix.pageFilterRefs[ri].ent == i {
			pf := ix.pageFilterBuf[ix.pageFilterRefs[ri].from:ix.pageFilterRefs[ri].to]
			ri++
			pfLen := len(pf)
			front := int(ent.front)
			copy(w.block[oldOff+front+shift:], w.block[oldOff+front:oldOff+oldLength])
			shift -= pfLen
			newOff := oldOff + shift
			copy(w.block[newOff+front:], pf)
			if shift > 0 && front > 0 {
				copy(w.block[newOff:], w.block[oldOff:oldOff+front])
			}
			ent.off = uint32(newOff)
			ent.flags |= flagPageFilter
			ent.front += uint32(pfLen)
			ent.frontCRC = crc32.Update(ent.frontCRC, castagnoli, pf)
			ent.length += uint32(pfLen)
			if ent.enc == encDict {
				ent.head += uint32(pfLen)
				ent.headCRC = crc32.Checksum(w.block[newOff:newOff+int(ent.head)], castagnoli)
			} else {
				ent.crc = crc32.Checksum(w.block[newOff:newOff+int(ent.length)], castagnoli)
			}
			w.hasPageFilter = true

			continue
		}
		if shift > 0 {
			if oldLength > 0 {
				copy(w.block[oldOff+shift:], w.block[oldOff:oldOff+oldLength])
			}
			ent.off += uint32(shift)
		}
	}
}

func (w *Writer) resetBlockWordIndexes() {
	w.blockWordDirBuf = w.blockWordDirBuf[:0]
	w.blockWordListBuf = w.blockWordListBuf[:0]
	w.blockWordEntries = w.blockWordEntries[:0]
	w.blockSecLens = w.blockSecLens[:0]
	w.blockSharedWord = sharedWordLoc{}
}

// stageBlockSharedWordIndex splits an encoded shared small-column WordIndex
// ([lists][dir]) and stages it under (noPath, 0) for co-located writing behind
// the block's filter group.
func (w *Writer) stageBlockSharedWordIndex(index []byte) {
	listsLen := int(binary.LittleEndian.Uint32(index[len(index)-indexTrailer+4:]))
	_, dirLen, lLen, err := w.stageWordIndexBytes(noPath, 0, index[listsLen:], index[:listsLen], false)
	if err != nil {
		w.err = err

		return
	}
	w.blockSharedWord = sharedWordLoc{dirLen: dirLen, listsLen: lLen}
}

// copySharedWordIndex verifies and copies blockIdx's shared small-column
// WordIndex from src into w's per-block staging buffers without re-encoding.
func (w *Writer) copySharedWordIndex(src *Part, blockIdx int) error {
	sw := src.sharedWords[blockIdx]
	if sw.dirLen == 0 {
		return nil
	}
	ref := ColumnRef{
		PathID:       noPath,
		Kind:         0,
		enc:          encFlat,
		flags:        flagIndexed,
		slot:         src.sharedWordSlotBase + uint32(blockIdx),
		wordDirOff:   sw.dirOff,
		indexDir:     sw.dirLen,
		wordListsOff: sw.listsOff,
		wordListsLen: sw.listsLen,
		index:        sw.dirLen + sw.listsLen,
	}
	_, dirLen, listsLen, err := w.copyWordIndex(src, blockIdx, &ref, nil)
	if err != nil {
		return err
	}
	w.blockSharedWord = sharedWordLoc{dirLen: dirLen, listsLen: listsLen}

	return nil
}

// stageBlockWordIndex splits an encoded WordIndex ([lists][dir]) and stages it
// into the writer's per-block staging buffers, setting ent's index metadata.
func (w *Writer) stageBlockWordIndex(ent *dirEntry, index []byte) {
	listsLen := int(binary.LittleEndian.Uint32(index[len(index)-indexTrailer+4:]))
	idxPlus1, dirLen, lLen, err := w.stageWordIndexBytes(ent.pathID, ent.kind, index[listsLen:], index[:listsLen], false)
	if err != nil {
		w.err = err

		return
	}
	ent.index = dirLen + lLen
	ent.indexDir = dirLen
	ent.indexLists = lLen
	ent.flags |= flagIndexed
	ent.blockWordIdx = idxPlus1
}

// stageWordIndexBytes appends a validated WordIndex directory and its raw
// lists bytes into the per-block staging buffers. When legacySecTable is true
// (copyBlock from a legacy inline part), 8-byte secTable entries are expanded
// to 12-byte (off, storedLen, crc) entries for co-located patching in closeGroup.
func (w *Writer) stageWordIndexBytes(pathID uint32, kind vec.Kind, dirBytes, listsBytes []byte, legacySecTable bool) (idxPlus1, dirLen, listsLen uint32, err error) {
	if len(dirBytes) < indexTrailer || len(listsBytes) == 0 {
		return 0, 0, 0, ErrCorrupt
	}
	tr := dirBytes[len(dirBytes)-indexTrailer:]
	words := binary.LittleEndian.Uint32(tr[0:])
	trLists := binary.LittleEndian.Uint32(tr[4:])
	wordBytes := binary.LittleEndian.Uint32(tr[8:])
	universe := binary.LittleEndian.Uint32(tr[12:])
	rawGroups := binary.LittleEndian.Uint32(tr[16:])
	flags := rawGroups &^ indexGroupsMask
	groups := rawGroups & indexGroupsMask
	if int(trLists) != len(listsBytes) {
		return 0, 0, 0, ErrCorrupt
	}
	if flags&flagIndexSummaryExt != 0 {
		w.hasWordSummaryExt = true
	}
	if flags&flagIndexSummaryV2 != 0 {
		w.hasWordSummaryV2 = true
	}
	if flags&flagIndexGroupCounts != 0 {
		w.hasWordGroupCounts = true
	}
	dirFrom := len(w.blockWordDirBuf)
	listsFrom := len(w.blockWordListBuf)
	w.blockWordListBuf = append(w.blockWordListBuf, listsBytes...)
	listsTo := len(w.blockWordListBuf)

	var secCount uint8
	var hasCodesSec bool
	var secTableOff uint32
	secLensFrom := len(w.blockSecLens)

	if flags&flagIndexSections != 0 {
		wordSecBytes := (words + 1) / 2
		bucketsBytes := ((words + wordBucket - 1) / wordBucket) * 4
		secTableStart := int(wordBytes) + int(words)*wordEntry + int(wordSecBytes) + int(bucketsBytes)
		tailBytes := dirTailBytesForFlags(flags, int(groups), int(universe))
		secTableEnd := len(dirBytes) - tailBytes
		if secTableStart < 0 || secTableStart+1 > secTableEnd {
			return 0, 0, 0, ErrCorrupt
		}
		nListSecs := int(dirBytes[secTableStart])
		if nListSecs < 2 || nListSecs > maxListSections {
			return 0, 0, 0, ErrCorrupt
		}
		totalSecs := nListSecs
		if groups != 0 {
			totalSecs++
			hasCodesSec = true
		}
		secCount = uint8(nListSecs)
		secTableOff = uint32(secTableStart)
		if legacySecTable {
			if secTableEnd-secTableStart != 1+totalSecs*8 {
				return 0, 0, 0, ErrCorrupt
			}
			w.blockWordDirBuf = append(w.blockWordDirBuf, dirBytes[:secTableStart]...)
			w.blockWordDirBuf = append(w.blockWordDirBuf, byte(nListSecs))
			var sum uint64
			for k := range totalSecs {
				sl := binary.LittleEndian.Uint32(dirBytes[secTableStart+1+k*8:])
				scrc := binary.LittleEndian.Uint32(dirBytes[secTableStart+1+k*8+4:])
				if sl == 0 {
					return 0, 0, 0, ErrCorrupt
				}
				sum += uint64(sl)
				w.blockWordDirBuf = binary.LittleEndian.AppendUint32(w.blockWordDirBuf, 0)
				w.blockWordDirBuf = binary.LittleEndian.AppendUint32(w.blockWordDirBuf, sl)
				w.blockWordDirBuf = binary.LittleEndian.AppendUint32(w.blockWordDirBuf, scrc)
				w.blockSecLens = append(w.blockSecLens, sl)
			}
			if sum != uint64(len(listsBytes)) {
				return 0, 0, 0, ErrCorrupt
			}
			w.blockWordDirBuf = append(w.blockWordDirBuf, dirBytes[secTableEnd:]...)
		} else {
			if secTableEnd-secTableStart != 1+totalSecs*12 {
				return 0, 0, 0, ErrCorrupt
			}
			w.blockWordDirBuf = append(w.blockWordDirBuf, dirBytes...)
			var sum uint64
			for k := range totalSecs {
				sl := binary.LittleEndian.Uint32(dirBytes[secTableStart+1+k*12+4:])
				if sl == 0 {
					return 0, 0, 0, ErrCorrupt
				}
				sum += uint64(sl)
				w.blockSecLens = append(w.blockSecLens, sl)
			}
			if sum != uint64(len(listsBytes)) {
				return 0, 0, 0, ErrCorrupt
			}
		}
	} else {
		w.blockWordDirBuf = append(w.blockWordDirBuf, dirBytes...)
	}
	dirTo := len(w.blockWordDirBuf)
	w.blockWordEntries = append(w.blockWordEntries, stagedWordIndex{
		pathID:      pathID,
		kind:        kind,
		dirFrom:     dirFrom,
		dirTo:       dirTo,
		listsFrom:   listsFrom,
		listsTo:     listsTo,
		secCount:    secCount,
		hasCodesSec: hasCodesSec,
		secTableOff: secTableOff,
		secLensFrom: secLensFrom,
	})

	return uint32(len(w.blockWordEntries)), uint32(dirTo - dirFrom), uint32(listsTo - listsFrom), nil
}

// copyWordIndex verifies and copies raw WordIndex directory and list section
// bytes from src (either legacy inline or co-located IncompatGroupWordIndex)
// into w's per-block staging buffers without re-tokenizing or re-compressing.
func (w *Writer) copyWordIndex(src *Part, blockIdx int, ref *ColumnRef, blockData []byte) (idxPlus1, dirLen, listsLen uint32, err error) {
	srcGroupWordIndex := src.incompatFlags&IncompatGroupWordIndex != 0
	if !srcGroupWordIndex {
		if ref.index < indexTrailer || uint64(ref.off)+uint64(ref.length)+uint64(ref.index) > uint64(len(blockData)) {
			return 0, 0, 0, ErrCorrupt
		}
		ixb := blockData[ref.off+ref.length : ref.off+ref.length+ref.index]
		words, lists, wordBytes, ok := ref.indexShape(ixb)
		if !ok {
			return 0, 0, 0, ErrCorrupt
		}
		dirBytes := ixb[lists:]
		listsBytes := ixb[:lists]
		if err := verifyWordIndexDirAndLists(src, ref.slot, dirBytes, listsBytes, words, wordBytes, false); err != nil {
			return 0, 0, 0, err
		}

		return w.stageWordIndexBytes(ref.PathID, ref.Kind, dirBytes, listsBytes, true)
	}

	g := &src.groups[src.groupOf(blockIdx)]
	dirAbsOff := g.wordDirsOff + uint64(ref.wordDirOff)
	var dirBytes []byte
	if src.blocks != nil {
		dirBytes = src.blocks[dirAbsOff : dirAbsOff+uint64(ref.indexDir)]
	} else {
		view, perr := src.source.PinRange(context.Background(), int64(dirAbsOff), int64(ref.indexDir))
		if perr != nil {
			return 0, 0, 0, perr
		}
		if len(view.Data) != int(ref.indexDir) {
			view.Release()

			return 0, 0, 0, ErrCorrupt
		}
		defer view.Release()
		dirBytes = view.Data
	}
	words, lists, wordBytes, ok := ref.indexDirShape(dirBytes, true, g.wordListsLen)
	if !ok {
		return 0, 0, 0, ErrCorrupt
	}
	tr := dirBytes[len(dirBytes)-indexTrailer:]
	if word, bit := soundBit(src.soundIndex, ref.slot); word.Load()&bit == 0 {
		if crc32.Checksum(dirBytes[:len(dirBytes)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
			return 0, 0, 0, ErrCorrupt
		}
		word.Or(bit)
	}
	rawGroups := binary.LittleEndian.Uint32(tr[16:])
	flags := rawGroups &^ indexGroupsMask
	groups := rawGroups & indexGroupsMask
	listsOrTableCRC := binary.LittleEndian.Uint32(tr[20:])

	if flags&flagIndexSections == 0 {
		listsAbsOff := g.wordListsOff + uint64(ref.wordListsOff)
		var listsBytes []byte
		if src.blocks != nil {
			listsBytes = src.blocks[listsAbsOff : listsAbsOff+uint64(lists)]
		} else {
			view, perr := src.source.PinRange(context.Background(), int64(listsAbsOff), int64(lists))
			if perr != nil {
				return 0, 0, 0, perr
			}
			if len(view.Data) != lists {
				view.Release()

				return 0, 0, 0, ErrCorrupt
			}
			defer view.Release()
			listsBytes = view.Data
		}
		if word, bit := soundBit(src.soundLists, ref.slot); word.Load()&bit == 0 {
			if crc32.Checksum(listsBytes, castagnoli) != listsOrTableCRC {
				return 0, 0, 0, ErrCorrupt
			}
			word.Or(bit)
		}

		return w.stageWordIndexBytes(ref.PathID, ref.Kind, dirBytes, listsBytes, false)
	}

	// Multi-section co-located source: verify secTable CRC and copy each raw
	// compressed section blob without decompression or re-compression.
	wordSecBytes := (words + 1) / 2
	bucketsBytes := ((words + wordBucket - 1) / wordBucket) * 4
	secTableStart := wordBytes + words*wordEntry + wordSecBytes + bucketsBytes
	universe := int(binary.LittleEndian.Uint32(tr[12:]))
	tailBytes := dirTailBytesForFlags(flags, int(groups), universe)
	secTable := dirBytes[secTableStart : len(dirBytes)-tailBytes]
	if crc32.Checksum(secTable, castagnoli) != listsOrTableCRC {
		return 0, 0, 0, ErrCorrupt
	}
	nListSecs := int(secTable[0])
	totalSecs := nListSecs
	if groups != 0 {
		totalSecs++
	}
	listsScratch := w.ix.section[:0]
	secWord := &src.soundListSecs[ref.slot]
	for k := range totalSecs {
		off := binary.LittleEndian.Uint32(secTable[1+k*12:])
		sl := binary.LittleEndian.Uint32(secTable[1+k*12+4:])
		scrc := binary.LittleEndian.Uint32(secTable[1+k*12+8:])
		secAbsOff := g.wordListsOff + uint64(off)
		var secRaw []byte
		var view SectionView
		if src.blocks != nil {
			secRaw = src.blocks[secAbsOff : secAbsOff+uint64(sl)]
		} else {
			var perr error
			view, perr = src.source.PinRange(context.Background(), int64(secAbsOff), int64(sl))
			if perr != nil {
				return 0, 0, 0, perr
			}
			if len(view.Data) != int(sl) {
				view.Release()

				return 0, 0, 0, ErrCorrupt
			}
			secRaw = view.Data
		}
		bit := uint32(1) << uint(k)
		if secWord.Load()&bit == 0 {
			if crc32.Checksum(secRaw, castagnoli) != scrc {
				view.Release()

				return 0, 0, 0, ErrCorrupt
			}
			secWord.Or(bit)
		}
		listsScratch = append(listsScratch, secRaw...)
		view.Release()
	}
	w.ix.section = listsScratch

	return w.stageWordIndexBytes(ref.PathID, ref.Kind, dirBytes, listsScratch, false)
}

func verifyWordIndexDirAndLists(src *Part, slot uint32, dirBytes, listsBytes []byte, words, wordBytes int, groupSecTable bool) error {
	tr := dirBytes[len(dirBytes)-indexTrailer:]
	if word, bit := soundBit(src.soundIndex, slot); word.Load()&bit == 0 {
		if crc32.Checksum(dirBytes[:len(dirBytes)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
			return ErrCorrupt
		}
		word.Or(bit)
	}
	rawGroups := binary.LittleEndian.Uint32(tr[16:])
	flags := rawGroups &^ indexGroupsMask
	groups := rawGroups & indexGroupsMask
	listsOrTableCRC := binary.LittleEndian.Uint32(tr[20:])
	if flags&flagIndexSections == 0 {
		if word, bit := soundBit(src.soundLists, slot); word.Load()&bit == 0 {
			if crc32.Checksum(listsBytes, castagnoli) != listsOrTableCRC {
				return ErrCorrupt
			}
			word.Or(bit)
		}

		return nil
	}
	wordSecBytes := (words + 1) / 2
	bucketsBytes := ((words + wordBucket - 1) / wordBucket) * 4
	secTableStart := wordBytes + words*wordEntry + wordSecBytes + bucketsBytes
	universe := int(binary.LittleEndian.Uint32(tr[12:]))
	tailBytes := dirTailBytesForFlags(flags, int(groups), universe)
	secTable := dirBytes[secTableStart : len(dirBytes)-tailBytes]
	if crc32.Checksum(secTable, castagnoli) != listsOrTableCRC {
		return ErrCorrupt
	}
	nListSecs := int(secTable[0])
	totalSecs := nListSecs
	if groups != 0 {
		totalSecs++
	}
	stride := 8
	lenOff := 0
	crcOff := 4
	if groupSecTable {
		stride = 12
		lenOff = 4
		crcOff = 8
	}
	secWord := &src.soundListSecs[slot]
	var pos uint32
	for k := range totalSecs {
		sl := binary.LittleEndian.Uint32(secTable[1+k*stride+lenOff:])
		scrc := binary.LittleEndian.Uint32(secTable[1+k*stride+crcOff:])
		if uint64(pos)+uint64(sl) > uint64(len(listsBytes)) {
			return ErrCorrupt
		}
		bit := uint32(1) << uint(k)
		if secWord.Load()&bit == 0 {
			if crc32.Checksum(listsBytes[pos:pos+sl], castagnoli) != scrc {
				return ErrCorrupt
			}
			secWord.Or(bit)
		}
		pos += sl
	}

	return nil
}

// promoteBlockWordIndexes moves the current block's staged WordIndex entries
// into the open filter group's staging buffers after filterBlock/joinGroup has
// assigned the block to its group.
func (w *Writer) promoteBlockWordIndexes(blockIdx int32, dirBase uint32) {
	w.sharedWords = append(w.sharedWords, w.blockSharedWord)
	if w.blockSharedWord.dirLen > 0 {
		w.hasSharedWordIndex = true
	}
	if len(w.blockWordEntries) == 0 {
		w.resetBlockWordIndexes()
		w.reserveGroupMem()

		return
	}
	w.hasGroupWordIndex = true
	dirBufBase := len(w.groupWordDirBuf)
	w.groupWordDirBuf = append(w.groupWordDirBuf, w.blockWordDirBuf...)
	listBufBase := len(w.groupWordListBuf)
	w.groupWordListBuf = append(w.groupWordListBuf, w.blockWordListBuf...)
	secLensBase := len(w.groupSecLens)
	w.groupSecLens = append(w.groupSecLens, w.blockSecLens...)
	for i := range w.blockWordEntries {
		e := w.blockWordEntries[i]
		e.blockIdx = blockIdx
		if e.pathID != noPath {
			e.dirPatchOff += dirBase
			e.listsOffPatch += dirBase
		}
		e.dirFrom += dirBufBase
		e.dirTo += dirBufBase
		e.listsFrom += listBufBase
		e.listsTo += listBufBase
		e.secLensFrom += secLensBase
		w.groupWordEntries = append(w.groupWordEntries, e)
	}
	w.resetBlockWordIndexes()
	w.reserveGroupMem()
}

// writeGroupWordIndexes lays out GroupWordDirs (ordered by pathID, kind,
// blockIdx) and GroupWordLists (ordered by pathID, kind, sectionTier, blockIdx)
// immediately behind the group's token filters, patches block directory offsets
// and multi-section CRCs, and streams both runs to w.w.
func (w *Writer) writeGroupWordIndexes(cg *closedGroupEntry) {
	n := len(w.groupWordEntries)
	if n == 0 {
		return
	}
	order := grow(w.groupWordOrder, n)
	for i := range n {
		order[i] = int32(i)
	}
	entries := w.groupWordEntries
	slices.SortFunc(order, func(a, b int32) int {
		ea, eb := &entries[a], &entries[b]

		return cmp.Or(
			cmp.Compare(ea.pathID, eb.pathID),
			cmp.Compare(ea.kind, eb.kind),
			cmp.Compare(ea.blockIdx, eb.blockIdx),
		)
	})
	w.groupWordOrder = order

	cg.colsFrom = len(w.closedGroupCols)
	var dirOff, listsOff uint32
	for colStart := 0; colStart < n; {
		first := &entries[order[colStart]]
		colEnd := colStart + 1
		for colEnd < n {
			cur := &entries[order[colEnd]]
			if cur.pathID != first.pathID || cur.kind != first.kind {
				break
			}
			colEnd++
		}
		colDirsStart := dirOff
		colListsStart := listsOff
		var tierMask uint32
		for _, idx := range order[colStart:colEnd] {
			e := &entries[idx]
			e.finalDirOff = dirOff
			dirOff += uint32(e.dirTo - e.dirFrom)
			if e.secCount == 0 {
				tierMask |= 1 << 0
			} else {
				tierMask |= (uint32(1) << e.secCount) - 1
				if e.hasCodesSec {
					tierMask |= 1 << maxListSections
				}
			}
		}
		for m := tierMask; m != 0; m &= m - 1 {
			tier := bits.TrailingZeros32(m)
			for _, idx := range order[colStart:colEnd] {
				e := &entries[idx]
				if e.secCount == 0 {
					if tier == 0 {
						e.finalListsOff = listsOff
						listsOff += uint32(e.listsTo - e.listsFrom)
					}

					continue
				}
				if tier < int(e.secCount) {
					patchAt := e.dirFrom + int(e.secTableOff) + 1 + tier*12
					binary.LittleEndian.PutUint32(w.groupWordDirBuf[patchAt:], listsOff)
					if tier == 0 {
						e.finalListsOff = listsOff
					}
					listsOff += w.groupSecLens[e.secLensFrom+tier]
				} else if tier == maxListSections && e.hasCodesSec {
					codesSlot := int(e.secCount)
					patchAt := e.dirFrom + int(e.secTableOff) + 1 + codesSlot*12
					binary.LittleEndian.PutUint32(w.groupWordDirBuf[patchAt:], listsOff)
					listsOff += w.groupSecLens[e.secLensFrom+codesSlot]
				}
			}
		}
		w.closedGroupCols = append(w.closedGroupCols, groupWordCol{
			pathID:   first.pathID,
			kind:     first.kind,
			dirsOff:  uint64(colDirsStart),
			dirsLen:  uint64(dirOff - colDirsStart),
			listsOff: uint64(colListsStart),
			listsLen: uint64(listsOff - colListsStart),
		})
		colStart = colEnd
	}
	cg.colsTo = len(w.closedGroupCols)

	// Patch block directory offsets, recompute multi-section secTable/dir CRCs,
	// and refresh dirCRC in w.index for every block touched in this group.
	dirty := w.groupDirtyBlocks[:0]
	for i := range entries {
		e := &entries[i]
		if e.pathID == noPath {
			sw := &w.sharedWords[e.blockIdx]
			sw.dirOff = e.finalDirOff
			sw.listsOff = e.finalListsOff
		} else {
			binary.LittleEndian.PutUint32(w.dirs[e.dirPatchOff:], e.finalDirOff)
			binary.LittleEndian.PutUint32(w.dirs[e.listsOffPatch:], e.finalListsOff)
			dirty = append(dirty, e.blockIdx)
		}
		if e.secCount >= 2 {
			dirBuf := w.groupWordDirBuf[e.dirFrom:e.dirTo]
			tr := dirBuf[len(dirBuf)-indexTrailer:]
			rawGroups := binary.LittleEndian.Uint32(tr[16:])
			flags := rawGroups &^ indexGroupsMask
			groups := int(rawGroups & indexGroupsMask)
			universe := int(binary.LittleEndian.Uint32(tr[12:]))
			tailBytes := dirTailBytesForFlags(flags, groups, universe)
			secTable := dirBuf[e.secTableOff : len(dirBuf)-tailBytes]
			binary.LittleEndian.PutUint32(tr[20:], crc32.Checksum(secTable, castagnoli))
			binary.LittleEndian.PutUint32(tr[24:], crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli))
		}
	}
	slices.Sort(dirty)
	dirty = slices.Compact(dirty)
	w.groupDirtyBlocks = dirty
	for _, bi := range dirty {
		ie := w.index[int(bi)*indexEntrySize:]
		dOff := binary.LittleEndian.Uint32(ie[40:])
		dLen := binary.LittleEndian.Uint32(ie[44:])
		binary.LittleEndian.PutUint32(ie[48:], crc32.Checksum(w.dirs[dOff:dOff+dLen], castagnoli))
	}

	// Stream GroupWordDirs in (pathID, kind, blockIdx) order.
	cg.wordDirsOff = w.off
	buf := w.pages[:0]
	for _, idx := range order {
		e := &entries[idx]
		src := w.groupWordDirBuf[e.dirFrom:e.dirTo]
		if len(buf)+len(src) >= groupFlush && len(buf) > 0 {
			w.write(buf)
			buf = buf[:0]
		}
		buf = append(buf, src...)
	}
	if len(buf) > 0 {
		w.write(buf)
		buf = buf[:0]
	}
	cg.wordDirsLen = uint64(dirOff)

	// Stream GroupWordLists in (pathID, kind, sectionTier, blockIdx) order.
	cg.wordListsOff = w.off
	for colStart := 0; colStart < n; {
		first := &entries[order[colStart]]
		colEnd := colStart + 1
		for colEnd < n {
			cur := &entries[order[colEnd]]
			if cur.pathID != first.pathID || cur.kind != first.kind {
				break
			}
			colEnd++
		}
		colLen := colEnd - colStart
		curPos := grow(w.groupSecCursor, colLen)
		var tierMask uint32
		for j := range colLen {
			e := &entries[order[colStart+j]]
			curPos[j] = e.listsFrom
			if e.secCount == 0 {
				tierMask |= 1 << 0
			} else {
				tierMask |= (uint32(1) << e.secCount) - 1
				if e.hasCodesSec {
					tierMask |= 1 << maxListSections
				}
			}
		}
		w.groupSecCursor = curPos
		for m := tierMask; m != 0; m &= m - 1 {
			tier := bits.TrailingZeros32(m)
			for j := range colLen {
				e := &entries[order[colStart+j]]
				var sec []byte
				if e.secCount == 0 {
					if tier != 0 {
						continue
					}
					sec = w.groupWordListBuf[e.listsFrom:e.listsTo]
				} else if tier < int(e.secCount) {
					sl := int(w.groupSecLens[e.secLensFrom+tier])
					sec = w.groupWordListBuf[curPos[j] : curPos[j]+sl]
					curPos[j] += sl
				} else if tier == maxListSections && e.hasCodesSec {
					sl := int(w.groupSecLens[e.secLensFrom+int(e.secCount)])
					sec = w.groupWordListBuf[curPos[j] : curPos[j]+sl]
					curPos[j] += sl
				} else {
					continue
				}
				if len(buf)+len(sec) >= groupFlush && len(buf) > 0 {
					w.write(buf)
					buf = buf[:0]
				}
				buf = append(buf, sec...)
			}
		}
		colStart = colEnd
	}
	if len(buf) > 0 {
		w.write(buf)
		buf = buf[:0]
	}
	w.pages = buf
	cg.wordListsLen = uint64(listsOff)

	w.groupWordDirBuf = w.groupWordDirBuf[:0]
	w.groupWordListBuf = w.groupWordListBuf[:0]
	w.groupWordEntries = w.groupWordEntries[:0]
	w.groupSecLens = w.groupSecLens[:0]
}

// resetIndexes empties what the indexes of a block were built from.
func (w *Writer) resetIndexes() {
	ix := &w.ix
	ix.bmOut = ix.bmOut[:0]
	ix.pairTokens, ix.pairIDs = ix.pairTokens[:0], ix.pairIDs[:0]
	ix.reps, ix.keyHashes, ix.pageCuts, ix.words = ix.reps[:0], ix.keyHashes[:0], ix.pageCuts[:0], ix.words[:0]
	ix.cols, ix.entryRows = ix.cols[:0], ix.entryRows[:0]
	ix.pageFilterBuf, ix.pageFilterRefs = ix.pageFilterBuf[:0], ix.pageFilterRefs[:0]
	ix.collecting, ix.idKind, ix.sortedKeep, ix.sortedReady = false, 0, 0, false
	w.small.reset()
}

// columnIndex returns the index of column c whose lists and directory take
// at most budget bytes (or nil when no word gets a list), together with an
// optional unlisted-token page-mask filter when c is multi-page and has
// unlisted tokens.
func (w *Writer) columnIndex(c *indexColumn, budget int) (out, pf []byte) {
	ix := &w.ix
	w.countTokens(c)
	if ent := &w.ents[c.ent]; ent.kind == vec.KindString {
		w.observeFreshWordCounts(ent.pathID, c)
	}
	universe := c.values
	if !c.dict {
		universe = w.blockRows
	}
	// The words, most rows first, priced: as many as fit the budget at
	// leastWordBytes a word.
	least := w.leastRows(budget / leastWordBytes)
	w.gatherPostings(c, least)
	order := ix.order[:0]
	ix.encoded = ix.encoded[:0]
	for i := range ix.tokens {
		t := &ix.tokens[i]
		if t.rows < least {
			continue
		}
		t.form, t.size = listForm(w.listIDs(c, t), universe)
		if int(t.size) > maxListBytes {
			continue
		}
		t.hasDigit = wordHasDigit(w.word(c, int32(i)))
		order = append(order, int32(i))
	}
	ix.order = w.mostRowsFirst(order)
	// The tries of the budget sort the priced words by their first sixteen
	// bytes; the eight after the head are read here, once.
	for _, i := range ix.order {
		if r := &ix.reps[c.keysFrom+int(i)]; r.n > 8 {
			r.next = headOf(ix.words[r.at+8 : r.at+uint32(r.n)])
		}
	}
	w.initOrderSort()
	defer func() { w.ix.sortedReady = false }()
	// The lists compress together, which the prices do not know. The words
	// that fit at their own size are encoded first, then those that fit at
	// the ratio the last encoding measured; between the most words that
	// fit and the fewest that do not, groups of equal rows are tried by
	// halves.
	path := int(w.ents[c.ent].pathID)
	for len(ix.scales) <= path {
		ix.scales = append(ix.scales, 1)
	}
	kept, scale := w.searchLists(budget, 0, float64(ix.scales[path]), &ix.tail, func(keep int) ([]byte, int, bool) {
		index, lists := w.encodeIndex(c, ix.order[:keep], universe)

		return index, lists, true
	})
	if kept > 0 {
		ix.scales[path] = float32(scale)
	}
	out = ix.tail[:0]
	finalKeep := 0
	if kept > 0 {
		out, finalKeep = ix.tail, kept
	}
	// Lists over groups of rows take the place of lists over rows where
	// they list more words in the budget, or as many in fewer bytes; with
	// more groups than a quarter of the values they never measured to.
	if !c.dict && kept > 0 && !w.fastWordIndex {
		most := c.values/4 + 1
		if index, lists, ok := w.encodeGroups(c, ix.order[:kept], most); ok && len(index) <= len(out) {
			g := &ix.groups
			g.tail = append(g.tail[:0], index...)
			gScale := 1.0
			if p := w.priced(kept); p > 0 {
				gScale = float64(lists) / float64(p)
			}
			more, _ := w.searchLists(budget, kept, gScale, &g.tail, func(keep int) ([]byte, int, bool) {
				return w.encodeGroups(c, ix.order[:keep], most)
			})
			if more == 0 {
				more = kept
			}
			if (more > kept || len(g.tail) < len(out)) && ix.groupFrequenciesFit(ix.order[:more]) {
				out, finalKeep = g.tail, more
			}
		}
	}
	var listed vec.Bitmap
	hasUnlisted := len(out) == 0 || c.hasOverflow || finalKeep < c.keysTo-c.keysFrom
	if len(out) > 0 && hasUnlisted {
		out, listed = w.fillUnlistedSummary(c, out, ix.order[:finalKeep], budget)
	}
	if hasUnlisted && c.cutsTo-c.cutsFrom >= 2 {
		pf = w.buildPageFilter(c, listed, ix.pageFilter[:0])
		if pf != nil {
			ix.pageFilter = pf
		}
	}

	if finalKeep > 0 {
		w.buildBM25(c, w.sortWords(c, ix.order[:finalKeep]), universe)
	}
	return out, pf
}

// fillUnlistedSummary populates the summary reserved before the trailer of out
// with every word of column c not in keptOrder (appending the v2 non-hex
// extension when any non-hex word is omitted, v1 is crowded, and budget permits),
// updates the directory checksum, and returns the updated slice and listed-token
// bitmap.
func (w *Writer) fillUnlistedSummary(c *indexColumn, out []byte, keptOrder []int32, budget int) ([]byte, vec.Bitmap) {
	ix := &w.ix
	n := c.keysTo - c.keysFrom
	listed := vec.Bitmap(grow(ix.listed, vec.BitmapWords(n)))
	clear(listed)
	for _, i := range keptOrder {
		listed.Set(int(i))
	}
	ix.listed = listed
	summary := c.overflow
	for i := 0; i < n; i++ {
		if listed.Get(i) {
			continue
		}
		r := &ix.reps[c.keysFrom+i]
		if !r.unlisted {
			summary.Add(ix.words[r.at : r.at+uint32(r.n)])
		}
	}
	trAt := len(out) - indexTrailer
	rawGroups := binary.LittleEndian.Uint32(out[trAt+16:])
	flags := rawGroups &^ indexGroupsMask
	sumSize := summaryBytesForFlags(flags)
	sumStart := trAt - sumSize
	lists := int(binary.LittleEndian.Uint32(out[trAt+4:]))
	if summary.hasNonHex() && summary.v1Crowded() && w.blockRows >= 4096 && budget >= unlistedSummaryV2Size && flags&flagIndexSummaryV2 == 0 {
		var tr [indexTrailer]byte
		copy(tr[:], out[trAt:])
		binary.LittleEndian.PutUint32(tr[16:], rawGroups|flagIndexSummaryV2)
		out = slices.Grow(out, unlistedSummaryV2Size)[:len(out)+unlistedSummaryV2Size]
		summary.put(out[sumStart : sumStart+unlistedSummaryV2Total])
		copy(out[len(out)-indexTrailer:], tr[:])
	} else {
		summary.put(out[sumStart:trAt])
	}
	binary.LittleEndian.PutUint32(out[len(out)-4:], crc32.Checksum(out[lists:len(out)-4], castagnoli))

	return out, listed
}

// searchLists returns the most of the priced words, more than lo, whose
// index that encode makes fits budget, and keeps that index in out; it
// returns 0 and keeps out when no more fit. scale is the ratio of the bytes
// of their lists to their prices that it starts from. encode reports false
// for an index that cannot fit. It returns too the ratio that the index it
// kept measured.
func (w *Writer) searchLists(budget, lo int, scale float64, out *[]byte, encode func(keep int) ([]byte, int, bool)) (int, float64) {
	maxTries := indexTries
	if w.fastWordIndex {
		maxTries = fastIndexTries
	}
	hi, kept, keptScale := len(w.ix.order)+1, 0, scale
	for range maxTries {
		keep := w.fitting(budget, scale)
		if keep <= lo || keep >= hi {
			keep = w.between(lo, hi)
		}
		if keep <= lo {
			break
		}
		index, lists, ok := encode(keep)
		if priced := w.priced(keep); priced > 0 && ok {
			scale = float64(lists) / float64(priced)
		}
		if !ok || len(index) > budget {
			hi = keep

			continue
		}
		lo, kept, keptScale, *out = keep, keep, scale, append((*out)[:0], index...)
		// An intermediate interleaved block accepts the first fit; final blocks
		// stop once within a thirty-second of the budget.
		if w.fastWordIndex || budget-len(index) < budget/32 {
			break
		}
	}

	return kept, keptScale
}

// leastRows returns the fewest rows of a word among the most words of a
// column with the most rows, ties included, 1 when it has no more words.
// An unlisted word has none.
func (w *Writer) leastRows(most int) uint32 {
	ix := &w.ix
	if len(ix.tokens) <= most {
		return 1
	}
	counts := grow(ix.rowCounts, w.blockRows+1)
	clear(counts)
	for i := range ix.tokens {
		counts[min(int(ix.tokens[i].rows), w.blockRows)]++
	}
	ix.rowCounts = counts
	n := 0
	for r := len(counts) - 1; r > 0; r-- {
		if n += int(counts[r]); n >= most {
			return uint32(r)
		}
	}

	return 1
}

// initOrderSort primes incremental prefix sorting for the current column's
// ix.order slice, reusing ix.values (dead after gatherPostings) for token
// order positions.
func (w *Writer) initOrderSort() {
	ix := &w.ix
	pos := grow(ix.values, len(ix.tokens))
	for i, tok := range ix.order {
		pos[tok] = uint32(i)
	}
	ix.values = pos
	ix.sortedKeep = 0
	ix.sortedReady = true
}

//go:noinline
func cmpRankKeysTail(a, b int32, reps []wordRep, words []byte) int {
	ra, rb := &reps[a], &reps[b]
	if ra.n <= 16 || rb.n <= 16 {
		return cmp.Compare(ra.n, rb.n)
	}

	return bytes.Compare(words[ra.at+16:ra.at+uint32(ra.n)], words[rb.at+16:rb.at+uint32(rb.n)])
}

func sortRankKeys(keys []rankKey, reps []wordRep, words []byte) {
	slices.SortFunc(keys, func(a, b rankKey) int {
		if a.key != b.key {
			if a.key < b.key {
				return -1
			}

			return 1
		}
		if a.next != b.next {
			if a.next < b.next {
				return -1
			}

			return 1
		}

		return cmpRankKeysTail(a.i, b.i, reps, words)
	})
}

// sortWords returns the words of order, of column c, by their bytes: by
// their first sixteen, as two big-endian words, and the rest where those
// are alike, as in numbers and identifiers of a long common prefix. Only
// the words of a try of the budget are sorted, not all that are priced;
// across tries of one column, already-sorted prefixes are merged or filtered
// instead of re-sorted from scratch.
func (w *Writer) sortWords(c *indexColumn, order []int32) []int32 {
	ix := &w.ix
	reps := ix.reps[c.keysFrom:]
	words := ix.words
	if !ix.sortedReady {
		keys := grow(ix.rankKeys, len(order))
		for j, i := range order {
			r := &reps[i]
			keys[j] = rankKey{bits.ReverseBytes64(r.head), bits.ReverseBytes64(r.next), i}
		}
		sortRankKeys(keys, reps, words)
		byWord := grow(ix.byWord, len(keys))
		for j, k := range keys {
			byWord[j] = k.i
		}
		ix.rankKeys, ix.byWord = keys, byWord

		return byWord
	}

	keep := len(order)
	if keep > ix.sortedKeep {
		if ix.sortedKeep == 0 {
			keys := grow(ix.rankKeys, keep)
			for j, i := range order {
				r := &reps[i]
				keys[j] = rankKey{bits.ReverseBytes64(r.head), bits.ReverseBytes64(r.next), i}
			}
			sortRankKeys(keys, reps, words)
			ix.rankKeys = keys
		} else {
			delta := order[ix.sortedKeep:keep]
			dkeys := grow(ix.deltaKeys, len(delta))
			for j, i := range delta {
				r := &reps[i]
				dkeys[j] = rankKey{bits.ReverseBytes64(r.head), bits.ReverseBytes64(r.next), i}
			}
			sortRankKeys(dkeys, reps, words)
			ix.deltaKeys = dkeys
			if cap(ix.rankKeys) < keep {
				grown := make([]rankKey, keep, max(2*cap(ix.rankKeys), keep))
				copy(grown, ix.rankKeys[:ix.sortedKeep])
				ix.rankKeys = grown
			} else {
				ix.rankKeys = ix.rankKeys[:keep]
			}
			// Merge backward in place using only the O(delta) dkeys scratch:
			// once dkeys is drained, the remaining prefix of rankKeys is in place.
			rk := ix.rankKeys
			p, q, out := ix.sortedKeep-1, len(dkeys)-1, keep-1
			for p >= 0 && q >= 0 {
				pa, qb := rk[p], dkeys[q]
				greater := false
				if pa.key != qb.key {
					greater = pa.key > qb.key
				} else if pa.next != qb.next {
					greater = pa.next > qb.next
				} else {
					greater = cmpRankKeysTail(pa.i, qb.i, reps, words) > 0
				}
				if greater {
					rk[out] = pa
					p--
				} else {
					rk[out] = qb
					q--
				}
				out--
			}
			if q >= 0 {
				copy(rk[:q+1], dkeys[:q+1])
			}
		}
		ix.sortedKeep = keep
	}

	if keep == ix.sortedKeep {
		byWord := grow(ix.byWord, keep)
		for j, k := range ix.rankKeys[:keep] {
			byWord[j] = k.i
		}
		ix.byWord = byWord

		return byWord
	}

	byWord := ix.byWord[:0]
	if cap(byWord) < keep {
		byWord = make([]int32, 0, keep)
	}
	pos := ix.values
	uKeep := uint32(keep)
	for _, k := range ix.rankKeys[:ix.sortedKeep] {
		if pos[k.i] < uKeep {
			byWord = append(byWord, k.i)
		}
	}
	ix.byWord = byWord

	return byWord
}

// rankKey is a word's first eight bytes and the eight after, big-endian,
// and its number.
type rankKey struct {
	key, next uint64
	i         int32
}

// wordHasDigit reports whether folded word w contains an ASCII digit.
func wordHasDigit(w []byte) bool {
	for _, b := range w {
		if b >= '0' && b <= '9' {
			return true
		}
	}

	return false
}

// mostRowsFirst returns the words of order, most rows first and non-digit
// words ahead of digit-bearing words on equal rows, sorted by counting.
func (w *Writer) mostRowsFirst(order []int32) []int32 {
	ix := &w.ix
	top := w.blockRows
	counts := grow(ix.rowCounts, 2*top+3)
	clear(counts)
	for _, i := range order {
		t := &ix.tokens[i]
		k := 2 * (top - min(int(t.rows), top))
		if t.hasDigit {
			k++
		}
		counts[k+1]++
	}
	for k := 1; k < len(counts); k++ {
		counts[k] += counts[k-1]
	}
	sorted := grow(ix.sorted, len(order))
	for _, i := range order {
		t := &ix.tokens[i]
		k := 2 * (top - min(int(t.rows), top))
		if t.hasDigit {
			k++
		}
		sorted[counts[k]] = i
		counts[k]++
	}
	ix.rowCounts, ix.sorted, ix.order = counts, order, sorted

	return sorted
}

// sameTier reports whether tokens a and b belong to the same tie group:
// identical row count and digit-bearing class.
func (w *Writer) sameTier(a, b int32) bool {
	ta, tb := &w.ix.tokens[a], &w.ix.tokens[b]

	return ta.rows == tb.rows && ta.hasDigit == tb.hasDigit
}

// priced returns the prices of the first keep of the priced words.
func (w *Writer) priced(keep int) int {
	n := 0
	for _, i := range w.ix.order[:keep] {
		n += int(w.ix.tokens[i].size)
	}

	return n
}

// between returns a number of the priced words that ends a tier of equal
// rows and digit class, more than lo and fewer than hi and near their middle,
// or lo when no tier ends between them.
func (w *Writer) between(lo, hi int) int {
	ix := &w.ix
	ends := func(k int) bool {
		return k == len(ix.order) || !w.sameTier(ix.order[k-1], ix.order[k])
	}
	mid := lo + (hi-lo)/2
	for k := max(mid, lo+1); k < hi && k <= len(ix.order); k++ {
		if ends(k) {
			return k
		}
	}
	for k := mid - 1; k > lo; k-- {
		if ends(k) {
			return k
		}
	}

	return lo
}

// fitting returns how many of the priced words, most rows first (non-digit
// words before digit-bearing words on equal rows) in whole tiers, fit budget
// with their lists at scale of their size.
func (w *Writer) fitting(budget int, scale float64) int {
	ix := &w.ix
	cost, keep := float64(indexTrailer+binaryMaxVarint), 0
	for i := 0; i < len(ix.order); {
		j, group := i, 0.0
		for ; j < len(ix.order) && w.sameTier(ix.order[j], ix.order[i]); j++ {
			t := &ix.tokens[ix.order[j]]
			group += scale*float64(t.size) + float64(wordEntry+2+int(t.bytes))
		}
		if cost+group > float64(budget) {
			break
		}
		cost, keep, i = cost+group, j, j
	}

	return keep
}

// binaryMaxVarint is the head of the lists section at most.
const binaryMaxVarint = 2 * 10

// listSectionDesc locates and checksums one independently compressed blob in
// a multi-section WordIndex lists region.
type listSectionDesc struct {
	off       uint32 // offset relative to WordIndex.listsOff
	storedLen uint32 // compressed blob bytes
	crc       uint32 // Castagnoli CRC32C of compressed blob
	rawLen    uint32 // expected uncompressed bytes (populated lazily from meta)
}

// partitionListSectionsCore assigns each token in order (sorted descending by
// row frequency) to a frequency-tiered mini-section [0..secCount) targeting
// listSectionTargetRaw uncompressed bytes per section (at most maxListSections).
// It records the section index of each token in *secOf and the raw byte length
// of each section in secRaw, returning secCount (1 if no split).
func partitionListSectionsCore(order []int32, secOf *[]uint8, numTokens int, secRaw *[maxListSections]uint32, sizeOf func(tok int32) uint16) int {
	totalRaw := 0
	for _, tok := range order {
		totalRaw += int(sizeOf(tok))
	}
	if totalRaw <= listSectionMinRaw || len(order) < 2 {
		return 1
	}
	target := max(listSectionTargetRaw, (totalRaw+maxListSections-1)/maxListSections)
	so := grow(*secOf, numTokens)
	*secRaw = [maxListSections]uint32{}
	k, curRaw := 0, 0
	for _, tok := range order {
		sz := int(sizeOf(tok))
		if sz > 0 && curRaw > 0 && k+1 < maxListSections && (curRaw >= target || (curRaw+sz > target && curRaw >= target/2)) {
			k++
			curRaw = 0
		}
		so[tok] = uint8(k)
		curRaw += sz
		secRaw[k] += uint32(sz)
	}
	secCount := k + 1
	// Merge a tiny tail section into the previous section to avoid paying a
	// Zstd frame header and section descriptor for a stub.
	if secCount > 1 && int(secRaw[secCount-1]) < target/4 {
		last := uint8(secCount - 1)
		for idx := len(order) - 1; idx >= 0 && so[order[idx]] == last; idx-- {
			so[order[idx]] = last - 1
		}
		secRaw[secCount-2] += secRaw[secCount-1]
		secRaw[secCount-1] = 0
		secCount--
	}
	*secOf = so

	return secCount
}

// partitionListSections assigns each token in order (sorted descending by row
// frequency) to a frequency-tiered mini-section [0..secCount).
func (w *Writer) partitionListSections(order []int32, secRaw *[maxListSections]uint32, sizeOf func(tok int32) uint16) int {
	return partitionListSectionsCore(order, &w.ix.secOf, len(w.ix.tokens), secRaw, sizeOf)
}

// encodeIndex returns the index of the words of order and the stored bytes
// of its lists.
func (w *Writer) encodeIndex(c *indexColumn, order []int32, universe int) (index []byte, lists int) {
	ix := &w.ix
	byWord := w.sortWords(c, order)
	var secRaw [maxListSections]uint32
	secCount := w.partitionListSections(order, &secRaw, func(tok int32) uint16 {
		return ix.tokens[tok].size
	})
	if secCount >= 2 {
		var secStart [maxListSections + 1]uint32
		for k := range secCount {
			secStart[k+1] = secStart[k] + secRaw[k]
		}
		secCursor := secStart
		data := grow(ix.lists, int(secStart[secCount]))
		wordSec := grow(ix.wordSec, (len(byWord)+1)/2)
		clear(wordSec)
		for j, i := range byWord {
			t := &ix.tokens[i]
			k := ix.secOf[i]
			if t.form != listSingle {
				if t.enc == 0 {
					t.enc = uint32(len(ix.encoded)) + 1
					ix.encoded = appendList(ix.encoded, w.listIDs(c, t), universe, t.form)
				}
				pos := secCursor[k]
				copy(data[pos:], ix.encoded[t.enc-1:t.enc-1+uint32(t.size)])
				secCursor[k] = pos + uint32(t.size)
			}
			wordSec[j>>1] |= k << ((uint(j) & 1) * 4)
		}
		ix.lists, ix.wordSec = data, wordSec
		var secDescs [maxListSections]listSectionDesc
		section := ix.section[:0]
		for k := range secCount {
			before := len(section)
			section = w.blobs.appendBlob(section, data[secStart[k]:secStart[k+1]], &w.e.zbuf)
			blob := section[before:]
			secDescs[k] = listSectionDesc{
				storedLen: uint32(len(blob)),
				crc:       crc32.Checksum(blob, castagnoli),
			}
		}
		ix.section = section

		return w.appendWordDirectory(c, section, byWord, nil, nil, universe, 0, nil, wordSec, secDescs[:secCount], secCount), len(section)
	}
	data := ix.lists[:0]
	for _, i := range byWord {
		t := &ix.tokens[i]
		if t.form == listSingle {
			continue
		}
		if t.enc == 0 {
			t.enc = uint32(len(ix.encoded)) + 1
			ix.encoded = appendList(ix.encoded, w.listIDs(c, t), universe, t.form)
		}
		data = append(data, ix.encoded[t.enc-1:t.enc-1+uint32(t.size)]...)
	}
	ix.lists = data
	section := w.blobs.appendBlob(ix.section[:0], data, &w.e.zbuf)
	ix.section = section

	return w.appendWordDirectory(c, section, byWord, nil, nil, universe, 0, nil, nil, nil, 0), len(section)
}

// countTokens sets ix.tokens to the distinct tokens of column c, each with
// the rows that hold it, and ix.values to the values or entries of each.
func (w *Writer) countTokens(c *indexColumn) {
	ix := &w.ix
	toks, ids := ix.pairTokens[c.from:c.to], ix.pairIDs[c.from:c.to]
	n := c.keysTo - c.keysFrom
	last, values := grow(ix.last, n), grow(ix.values, n)
	clear(last)
	clear(values)
	rows := values
	if c.dict {
		rows = grow(ix.rowsOf, n)
		clear(rows)
		ix.rowsOf = rows
	}
	// The pairs of a value come together, in the order of the values: a
	// token twice in one value repeats its last one.
	for k, t := range toks {
		if last[t] == ids[k]+1 {
			continue
		}
		last[t] = ids[k] + 1
		values[t]++
		if c.dict {
			rows[t] += c.entryRows[ids[k]]
		}
	}
	tokens := grow(ix.tokens, n)
	for i, r := range ix.reps[c.keysFrom:c.keysTo] {
		tokens[i] = indexToken{rows: rows[i], bytes: r.n}
		if r.unlisted {
			tokens[i].rows = 0
		}
	}
	ix.tokens, ix.last, ix.values = tokens, last, values
}

// gatherPostings sets ix.postings to the values or entries of each token of
// column c that at least least rows hold, ascending, from the token's at on.
func (w *Writer) gatherPostings(c *indexColumn, least uint32) {
	ix := &w.ix
	toks, ids := ix.pairTokens[c.from:c.to], ix.pairIDs[c.from:c.to]
	tokens, last, next := ix.tokens, ix.last, ix.values
	const skip = ^uint32(0)
	at := uint32(0)
	for i := range tokens {
		t := &tokens[i]
		if t.rows < least {
			next[i] = skip

			continue
		}
		t.at, t.n = at, next[i]
		at, next[i] = at+next[i], at
	}
	clear(last)
	postings := grow(ix.postings, int(at))
	// Spans are dead after tokenization. Retain the posting of each duplicate
	// until the final index budget and page masks have been settled.
	repeats := ix.spans[:0]
	for k, t := range toks {
		if next[t] == skip {
			continue
		}
		if last[t] == ids[k]+1 {
			tokens[t].repeated = true
			repeats = append(repeats, next[t]-1)
			continue
		}
		last[t] = ids[k] + 1
		postings[next[t]] = ids[k]
		next[t]++
	}
	ix.spans = repeats
	ix.postings = postings
}

func (w *Writer) groupPostings(t *indexToken) []uint32 {
	if t.at == allRowsPostings {
		return w.allRowsSlice()
	}

	return w.ix.postings[t.at : t.at+t.n]
}

// listIDs returns the values that the list of t holds: its entries in a
// dictionary chunk, the rows of its values in a flat one.
func (w *Writer) listIDs(c *indexColumn, t *indexToken) []uint32 {
	if t.at == allRowsPostings {
		return w.allRowsSlice()
	}
	ids := w.ix.postings[t.at : t.at+t.n]
	if c.dict || c.col == nil || !c.col.Sparse {
		return ids
	}
	rows := w.ix.rowIDs[:0]
	for _, v := range ids {
		rows = append(rows, uint32(c.col.Row(int(v))))
	}
	w.ix.rowIDs = rows

	return rows
}

// listForm returns the smallest form of a list of the ascending ids among
// universe values, and its bytes (0 for inline listSingle).
func listForm(ids []uint32, universe int) (form, size uint16) {
	if len(ids) == 1 && ids[0] <= maxListBytes {
		return listSingle, 0
	}
	best, n := listBitmap, (universe+7)/8
	if r := runsSize(ids); r < n {
		best, n = listRuns, r
	}
	if e := efSize(len(ids), universe); e < n {
		best, n = listEF, e
	}

	return uint16(best), uint16(min(n, maxListBytes+1))
}

// listMetaBytes returns the number of bytes the list of a directory entry
// occupies in the lists payload (0 for inline listSingle).
func listMetaBytes(meta uint16) uint32 {
	if meta>>14 == listSingle {
		return 0
	}

	return uint32(meta & maxListBytes)
}

func runsSize(ids []uint32) int {
	runs, size, end := 0, 0, uint32(0)
	for i := 0; i < len(ids); {
		j := i + 1
		for j < len(ids) && ids[j] == ids[j-1]+1 {
			j++
		}
		size += uvarintLen(uint64(ids[i]-end)) + uvarintLen(uint64(j-i-1))
		end, runs, i = ids[j-1]+1, runs+1, j
	}

	return size + uvarintLen(uint64(runs))
}

// efLow returns the low bits of an Elias-Fano list of n values among u.
func efLow(n, u int) uint {
	if n == 0 || u <= n {
		return 0
	}

	return uint(bits.Len(uint(u/n)) - 1)
}

func efSize(n, u int) int {
	low := efLow(n, u)

	return uvarintLen(uint64(n)) + (n*int(low)+n+u>>low+1+7)/8
}

// appendList appends the list of the ascending ids among universe values in
// form.
func appendList(dst []byte, ids []uint32, universe int, form uint16) []byte {
	switch form {
	case listBitmap:
		start := len(dst)
		dst = append(dst, make([]byte, (universe+7)/8)...)
		for _, v := range ids {
			dst[start+int(v>>3)] |= 1 << (v & 7)
		}
	case listRuns:
		runs := 0
		for i := 0; i < len(ids); i++ {
			if i == 0 || ids[i] != ids[i-1]+1 {
				runs++
			}
		}
		dst = binary.AppendUvarint(dst, uint64(runs))
		end := uint32(0)
		for i := 0; i < len(ids); {
			j := i + 1
			for j < len(ids) && ids[j] == ids[j-1]+1 {
				j++
			}
			dst = binary.AppendUvarint(dst, uint64(ids[i]-end))
			dst = binary.AppendUvarint(dst, uint64(j-i-1))
			end, i = ids[j-1]+1, j
		}
	case listEF:
		n := len(ids)
		dst = binary.AppendUvarint(dst, uint64(n))
		low := efLow(n, universe)
		bitsLen := n*int(low) + n + universe>>low + 1
		start := len(dst)
		dst = append(dst, make([]byte, (bitsLen+7)/8)...)
		buf := dst[start:]
		for i, v := range ids {
			if low > 0 {
				setBits(buf, i*int(low), uint64(v)&(1<<low-1), low)
			}
			at := n*int(low) + int(v>>low) + i
			buf[at>>3] |= 1 << (at & 7)
		}
	case listSingle:
	}

	return dst
}

// setBits ors the width low bits of v into buf from bit at on.
func setBits(buf []byte, at int, v uint64, width uint) {
	if i := at >> 3; i+8 <= len(buf) && width <= 56 {
		binary.LittleEndian.PutUint64(buf[i:], binary.LittleEndian.Uint64(buf[i:])|v<<(at&7))

		return
	}
	for k := uint(0); k < width; k++ {
		if v>>k&1 != 0 {
			b := at + int(k)
			buf[b>>3] |= 1 << (b & 7)
		}
	}
}

// splitIndex leaves to c.length the chunk before the index, of c.index
// bytes, and reports whether the index fits the chunk.
func (c *ColumnRef) splitIndex() bool {
	if c.index < indexTrailer || c.index > c.length || c.head > c.length-c.index || c.front > c.length-c.index ||
		(c.flags&flagPaged == 0 && c.enc != encDict) {
		return false
	}
	if c.indexDir != 0 && (c.indexDir < indexTrailer || c.indexDir > c.index) {
		return false
	}
	if c.hasInlinePresence() && c.presence > c.length-c.index {
		return false
	}
	c.length -= c.index

	return true
}

const (
	wordDirSecLegacy = 0 // 8-byte (storedLen, crc) entries only
	wordDirSecGroup  = 1 // 12-byte (off, storedLen, crc) entries bounded by groupWordListsLen
	wordDirSecAny    = 2 // 12-byte or 8-byte entries (standalone DecodeWordDir)
)

// parseWordDirShape validates the structural layout and trailer of dirBuf and
// returns its word count, lists length, wordBytes, and secTable entry stride
// (0 for single-section, 8 for legacy, 12 for LXPT v1 / group-word-index).
func parseWordDirShape(dirBuf []byte, secMode int, groupWordListsLen uint64) (words, lists, wordBytes, stride int, ok bool) {
	if len(dirBuf) < indexTrailer {
		return 0, 0, 0, 0, false
	}
	tr := dirBuf[len(dirBuf)-indexTrailer:]
	w, l, b := uint64(binary.LittleEndian.Uint32(tr)), uint64(binary.LittleEndian.Uint32(tr[4:])),
		uint64(binary.LittleEndian.Uint32(tr[8:]))
	if l == 0 || (w == 0 && b != 0) || w > uint64(len(dirBuf))/wordEntry || b > uint64(len(dirBuf)) {
		return 0, 0, 0, 0, false
	}
	u := uint64(binary.LittleEndian.Uint32(tr[12:]))
	rawGroups := binary.LittleEndian.Uint32(tr[16:])
	flags := rawGroups &^ indexGroupsMask
	groups := rawGroups & indexGroupsMask
	if flags&^(flagIndexComplete|flagIndexSummary|flagIndexSections|flagIndexSummaryExt|flagIndexSummaryV2|flagIndexGroupCounts) != 0 ||
		flags&(flagIndexComplete|flagIndexSummary) == flagIndexComplete|flagIndexSummary ||
		(flags&flagIndexSummaryExt != 0 && flags&flagIndexSummary == 0) ||
		(flags&flagIndexSummaryV2 != 0 && flags&(flagIndexSummary|flagIndexSummaryExt) != flagIndexSummary|flagIndexSummaryExt) {
		return 0, 0, 0, 0, false
	}
	var gcBytes uint64
	if flags&flagIndexGroupCounts != 0 {
		if groups == 0 || u == 0 || uint64(groups) > u+1 {
			return 0, 0, 0, 0, false
		}
		elemSize := uint64(2)
		if u > math.MaxUint16 {
			elemSize = 4
		}
		gcBytes = uint64(groups) * elemSize
		if gcBytes > uint64(len(dirBuf)) {
			return 0, 0, 0, 0, false
		}
	}
	summary := uint64(summaryBytesForFlags(flags))
	tailBytes := gcBytes + summary + indexTrailer
	buckets := (w + wordBucket - 1) / wordBucket
	if flags&flagIndexSections == 0 {
		return int(w), int(l), int(b), 0, b+w*wordEntry+buckets*4+tailBytes == uint64(len(dirBuf))
	}
	wordSecBytes := (w + 1) / 2
	secTableOff := b + w*wordEntry + wordSecBytes + buckets*4
	if secTableOff+1+tailBytes > uint64(len(dirBuf)) {
		return 0, 0, 0, 0, false
	}
	secTable := dirBuf[secTableOff : uint64(len(dirBuf))-tailBytes]
	nListSecs := uint64(secTable[0])
	if nListSecs < 2 || nListSecs > maxListSections {
		return 0, 0, 0, 0, false
	}
	totalSecs := nListSecs
	if groups != 0 {
		totalSecs++
	}
	var st uint64
	switch secMode {
	case wordDirSecLegacy:
		st = 8
	case wordDirSecGroup:
		st = 12
	default:
		switch uint64(len(secTable)) {
		case 1 + totalSecs*12:
			st = 12
		case 1 + totalSecs*8:
			st = 8
		default:
			return 0, 0, 0, 0, false
		}
	}
	if uint64(len(secTable)) != 1+totalSecs*st {
		return 0, 0, 0, 0, false
	}
	var sum uint64
	for k := range totalSecs {
		var sl uint64
		if st == 12 {
			off := uint64(binary.LittleEndian.Uint32(secTable[1+k*12:]))
			sl = uint64(binary.LittleEndian.Uint32(secTable[1+k*12+4:]))
			if sl == 0 {
				return 0, 0, 0, 0, false
			}
			if secMode == wordDirSecGroup && (off > groupWordListsLen || sl > groupWordListsLen-off) {
				return 0, 0, 0, 0, false
			}
		} else {
			sl = uint64(binary.LittleEndian.Uint32(secTable[1+k*8:]))
			if sl == 0 {
				return 0, 0, 0, 0, false
			}
		}
		sum += sl
	}
	if sum != l {
		return 0, 0, 0, 0, false
	}

	return int(w), int(l), int(b), int(st), true
}

// indexDirShape validates a trailing WordIndex directory slice dirBuf (length
// indexDirLen, excluding the leading lists payload) against ref.index and
// returns its word count, lists length, and wordBytes. When groupWordIndex is
// true, secTable entries carry 12-byte (off, storedLen, crc) descriptors whose
// offsets are bounded by groupWordListsLen.
func (c *ColumnRef) indexDirShape(dirBuf []byte, groupWordIndex bool, groupWordListsLen uint64) (words, lists, wordBytes int, ok bool) {
	if len(dirBuf) < indexTrailer || uint64(len(dirBuf)) > uint64(c.index) {
		return 0, 0, 0, false
	}
	secMode := wordDirSecLegacy
	if groupWordIndex {
		secMode = wordDirSecGroup
	}
	w, l, b, stride, valid := parseWordDirShape(dirBuf, secMode, groupWordListsLen)
	if !valid || uint64(l)+uint64(len(dirBuf)) != uint64(c.index) {
		return 0, 0, 0, false
	}
	if stride == 0 && groupWordIndex && uint64(c.wordListsOff)+uint64(l) > groupWordListsLen {
		return 0, 0, 0, false
	}

	return w, l, b, true
}

// indexShape returns the words of the index that ends chunk, the bytes of
// its lists and of its words, and whether its trailer fits its length.
func (c *ColumnRef) indexShape(chunk []byte) (words, lists, wordBytes int, ok bool) {
	if int(c.index) > len(chunk) || c.index < indexTrailer {
		return 0, 0, 0, false
	}
	ixb := chunk[len(chunk)-int(c.index):]
	l := uint64(binary.LittleEndian.Uint32(ixb[len(ixb)-indexTrailer+4:]))
	if l+indexTrailer > uint64(c.index) {
		return 0, 0, 0, false
	}

	return c.indexDirShape(ixb[l:], false, 0)
}

// WordIndex is the index of the words of one column of a block.
type WordIndex struct {
	b        *Block
	p        *Part
	ctx      context.Context
	slot     uint32
	listsCRC uint32
	entries  bool
	// complete is set when every distinct word of the column has a list.
	// When complete is false and hasSummary is true, summary covers all
	// omitted words (parsed lazily from summaryBuf when verified == true).
	complete      bool
	hasSummary    bool
	summaryParsed bool
	summaryBuf    []byte
	summary       UnlistedSummary
	// groups, when not 0, is the number of groups of rows that the lists
	// range over; groupCounts is a zero-copy slice of dirBuf holding per-group
	// row counts when flagIndexGroupCounts is set; codes holds the group of
	// each row once read, and member marks the groups of a list.
	groups      int
	groupCounts []byte
	codes       []uint32
	member      []uint64
	glist       []uint32
	union       vec.Bitmap
	// words, meta, wordSec and buckets are the words of the directory, their
	// rows and lists, optional packed 4-bit section indices, and where their
	// buckets start; n is the number of words, and cur holds the word that a
	// search of a bucket is at.
	words, meta, wordSec, buckets []byte
	n                             int
	cur                           []byte
	lists                         []byte
	listsOff                      uint32
	listsLen                      uint32
	groupLists                    bool
	groupListsOff                 uint64
	universe                      int
	// Single-section (secCount == 0) decoded lists and offsets.
	decoded       []byte
	offs          []uint32
	codesOff      int
	read          bool
	listsVerified bool
	// Multi-section (secCount >= 2) lazy section state.
	secCount    uint8
	hasCodesSec bool
	offsReady   bool
	codesLoaded bool
	secLoaded   uint16
	secDescs    [maxListSections + 1]listSectionDesc
	secRaw      [maxListSections + 1][]byte
	secDecoded  [maxListSections][]byte
	codesBuf    []byte
	secAcct     mem.Account
	secBudget   *mem.Budget
	bm          *BM25Index
}

// bindWordDir populates x's directory metadata, validates secTable CRC,
// universe/groups bounds, and monotonic bucket offsets, and resets list decode
// state while preserving x's reusable scratch buffers.
func bindWordDir(dirBuf []byte, words, lists, wordBytes, stride, universe int, entries bool, x *WordIndex) error {
	return bindWordDirChecked(dirBuf, words, lists, wordBytes, stride, universe, entries, false, x)
}

// bindWordDirChecked populates x's directory metadata. When verified is true
// (soundIndex already confirmed dirBuf's CRC and structural invariants on an
// earlier read), it skips redundant secTable CRC, bucket monotonicity checks,
// and eager UnlistedSummary unpacking.
func bindWordDirChecked(dirBuf []byte, words, lists, wordBytes, stride, universe int, entries, verified bool, x *WordIndex) error {
	tr := dirBuf[len(dirBuf)-indexTrailer:]
	rawGroups := binary.LittleEndian.Uint32(tr[16:])
	flags := rawGroups &^ indexGroupsMask
	summaryBytes := summaryBytesForFlags(flags)
	x.complete = flags&flagIndexComplete != 0
	x.hasSummary = flags&flagIndexSummary != 0
	if x.hasSummary {
		x.summaryBuf = dirBuf[len(dirBuf)-indexTrailer-summaryBytes : len(dirBuf)-indexTrailer]
		if verified {
			x.summaryParsed = false
		} else {
			x.summary.readFrom(x.summaryBuf)
			x.summaryParsed = true
		}
	} else {
		x.summaryBuf = nil
		x.summaryParsed = true
		x.summary = UnlistedSummary{}
	}
	x.listsCRC = binary.LittleEndian.Uint32(tr[20:])
	x.entries = entries
	x.listsLen = uint32(lists)
	x.words, x.n = dirBuf[:wordBytes], words
	entriesEnd := wordBytes + words*wordEntry
	x.meta = dirBuf[wordBytes:entriesEnd]
	x.universe, x.groups = int(binary.LittleEndian.Uint32(tr[12:])), int(rawGroups&indexGroupsMask)
	gcBytes := groupCountsBytesForFlags(flags, x.groups, x.universe)
	tailBytes := gcBytes + summaryBytes + indexTrailer
	if gcBytes > 0 {
		gcEnd := len(dirBuf) - indexTrailer - summaryBytes
		x.groupCounts = dirBuf[gcEnd-gcBytes : gcEnd]
	} else {
		x.groupCounts = nil
	}
	if flags&flagIndexSections != 0 {
		wordSecBytes := (words + 1) / 2
		bucketsBytes := ((words + wordBucket - 1) / wordBucket) * 4
		wordSecEnd := entriesEnd + wordSecBytes
		bucketsEnd := wordSecEnd + bucketsBytes
		x.wordSec = dirBuf[entriesEnd:wordSecEnd]
		x.buckets = dirBuf[wordSecEnd:bucketsEnd]
		secTable := dirBuf[bucketsEnd : len(dirBuf)-tailBytes]
		if !verified && crc32.Checksum(secTable, castagnoli) != x.listsCRC {
			return ErrCorrupt
		}
		nListSecs := int(secTable[0])
		x.secCount = uint8(nListSecs)
		x.hasCodesSec = x.groups != 0
		totalSecs := nListSecs
		if x.hasCodesSec {
			totalSecs++
		}
		if stride == 12 {
			for k := range totalSecs {
				off := binary.LittleEndian.Uint32(secTable[1+k*12:])
				sl := binary.LittleEndian.Uint32(secTable[1+k*12+4:])
				scrc := binary.LittleEndian.Uint32(secTable[1+k*12+8:])
				x.secDescs[k] = listSectionDesc{off: off, storedLen: sl, crc: scrc}
			}
		} else {
			var off uint32
			for k := range totalSecs {
				sl := binary.LittleEndian.Uint32(secTable[1+k*8:])
				scrc := binary.LittleEndian.Uint32(secTable[1+k*8+4:])
				x.secDescs[k] = listSectionDesc{off: off, storedLen: sl, crc: scrc}
				off += sl
			}
		}
	} else {
		x.wordSec = nil
		x.secCount = 0
		x.hasCodesSec = false
		x.buckets = dirBuf[entriesEnd : len(dirBuf)-tailBytes]
	}
	if !verified {
		// The lists range over the rows of the block, or over the entries of a
		// dictionary, which are no more than its values.
		if x.entries && (x.universe < 1 || x.universe > universe) || !x.entries && x.universe != universe {
			return ErrCorrupt
		}
		if x.groups != 0 && (x.entries || x.groups > x.universe+1) {
			return ErrCorrupt
		}
		if len(x.groupCounts) > 0 {
			var sum uint64
			if x.universe <= math.MaxUint16 {
				for g := range x.groups {
					sum += uint64(binary.LittleEndian.Uint16(x.groupCounts[g*2:]))
				}
			} else {
				for g := range x.groups {
					sum += uint64(binary.LittleEndian.Uint32(x.groupCounts[g*4:]))
				}
			}
			if sum != uint64(x.universe) {
				return ErrCorrupt
			}
		}
		// A bucket starts with a whole word, the first at 0; the rest ascend.
		last := -1
		for k := 0; k < len(x.buckets); k += 4 {
			at := int(binary.LittleEndian.Uint32(x.buckets[k:]))
			if at <= last || at >= len(x.words) || k == 0 && at != 0 {
				return ErrCorrupt
			}
			last = at
		}
	}
	x.read, x.listsVerified, x.offsReady, x.codesLoaded, x.secLoaded, x.offs = false, false, false, false, 0, x.offs[:0]
	x.secRaw = [maxListSections + 1][]byte{}

	return nil
}

func (x *WordIndex) ensureSummary() {
	if !x.summaryParsed {
		if len(x.summaryBuf) > 0 {
			x.summary.readFrom(x.summaryBuf)
		}
		x.summaryParsed = true
	}
}

// WordIndex points x at the index of the words of the column of ref, and
// reports false for a column without one. It checks the directory against
// its checksum, and the lists when they are first read. Under
// IncompatGroupWordIndex, directories are read from GroupWordDirs (coalesced
// across all blocks of the filter group) and lists from GroupWordLists.
func (b *Block) WordIndex(ref *ColumnRef, x *WordIndex) (bool, error) {
	if ref.bad {
		return false, ErrCorrupt
	}
	if ref.index == 0 {
		return false, nil
	}
	groupWI := b.part.hasGroupWordIndex()
	var dirBuf, listsBuf []byte
	var words, lists, wordBytes int
	var ok bool
	var listsOff uint32
	var groupListsOff uint64
	soundWord, soundBitMask := soundBit(b.part.soundIndex, ref.slot)
	wasVerified := groupWI && b.data != nil && soundWord.Load()&soundBitMask != 0
	if groupWI {
		g := &b.part.groups[b.part.groupOf(b.index)]
		dirAbsOff := g.wordDirsOff + uint64(ref.wordDirOff)
		groupListsOff = g.wordListsOff
		listsOff = ref.wordListsOff
		if b.data != nil {
			b.aheadGroupWordDirs(ref)
			dirBuf = b.part.blocks[dirAbsOff : dirAbsOff+uint64(ref.indexDir)]
			if wasVerified {
				tr := dirBuf[len(dirBuf)-indexTrailer:]
				words = int(binary.LittleEndian.Uint32(tr[0:]))
				lists = int(binary.LittleEndian.Uint32(tr[4:]))
				wordBytes = int(binary.LittleEndian.Uint32(tr[8:]))
				ok = true
			} else {
				words, lists, wordBytes, ok = ref.indexDirShape(dirBuf, true, g.wordListsLen)
				if !ok {
					return false, ErrCorrupt
				}
				tr := dirBuf[len(dirBuf)-indexTrailer:]
				if crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
					return false, ErrCorrupt
				}
			}
		} else {
			for attempt := range 2 {
				var err error
				if attempt == 0 {
					dirBuf, err = b.pinGroupWordDirs(ref)
				} else {
					dirBuf, err = b.pinPartSpan(dirAbsOff, uint64(ref.indexDir))
				}
				if err != nil {
					return false, err
				}
				w, l, wb, shapeOK := ref.indexDirShape(dirBuf, true, g.wordListsLen)
				crcOK := shapeOK
				if crcOK {
					tr := dirBuf[len(dirBuf)-indexTrailer:]
					if word, bit := soundBit(b.part.soundIndex, ref.slot); word.Load()&bit == 0 {
						if crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
							crcOK = false
						} else {
							word.Or(bit)
						}
					}
				}
				if crcOK {
					words, lists, wordBytes, ok = w, l, wb, true

					break
				}
				if attempt == 0 {
					if inv, hasInv := b.part.source.(RangeInvalidator); hasInv {
						b.evictOverlappingGroupPins(dirAbsOff, dirAbsOff+uint64(ref.indexDir))
						inv.InvalidateRange(int64(dirAbsOff), int64(ref.indexDir))

						continue
					}
				}

				return false, ErrCorrupt
			}
			if !ok {
				return false, ErrCorrupt
			}
		}
	} else {
		ixOff := ref.off + ref.length
		listsOff = ixOff
		if ref.indexDir > 0 {
			b.aheadIndexDir(ref)
			dirOff := ixOff + ref.index - ref.indexDir
			if b.data != nil {
				dirBuf = b.data[dirOff : dirOff+ref.indexDir]
				words, lists, wordBytes, ok = ref.indexDirShape(dirBuf, false, 0)
				if !ok {
					return false, ErrCorrupt
				}
				tr := dirBuf[len(dirBuf)-indexTrailer:]
				if word, bit := soundBit(b.part.soundIndex, ref.slot); word.Load()&bit == 0 {
					if crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
						return false, ErrCorrupt
					}
					word.Or(bit)
				}
				listsBuf = b.data[ixOff : ixOff+uint32(lists)]
			} else {
				var err error
				dirBuf, err = b.pinChecked(dirOff, ref.indexDir, func(buf []byte) bool {
					w, l, wb, shapeOK := ref.indexDirShape(buf, false, 0)
					if !shapeOK {
						return false
					}
					tr := buf[len(buf)-indexTrailer:]
					if word, bit := soundBit(b.part.soundIndex, ref.slot); word.Load()&bit == 0 {
						if crc32.Checksum(buf[:len(buf)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
							return false
						}
						word.Or(bit)
					}
					words, lists, wordBytes, ok = w, l, wb, true

					return true
				})
				if err != nil {
					return false, err
				}
			}
		} else {
			b.aheadIndex(ref)
			var ixb []byte
			if b.data != nil {
				ixb = b.data[ixOff : ixOff+ref.index]
				words, lists, wordBytes, ok = ref.indexShape(ixb)
				if !ok {
					return false, ErrCorrupt
				}
				tr := ixb[len(ixb)-indexTrailer:]
				if word, bit := soundBit(b.part.soundIndex, ref.slot); word.Load()&bit == 0 {
					if crc32.Checksum(ixb[lists:len(ixb)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
						return false, ErrCorrupt
					}
					word.Or(bit)
				}
			} else {
				var err error
				ixb, err = b.pinChecked(ixOff, ref.index, func(buf []byte) bool {
					w, l, wb, shapeOK := ref.indexShape(buf)
					if !shapeOK {
						return false
					}
					tr := buf[len(buf)-indexTrailer:]
					if word, bit := soundBit(b.part.soundIndex, ref.slot); word.Load()&bit == 0 {
						if crc32.Checksum(buf[l:len(buf)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
							return false
						}
						word.Or(bit)
					}
					words, lists, wordBytes, ok = w, l, wb, true

					return true
				})
				if err != nil {
					return false, err
				}
			}
			listsBuf = ixb[:lists]
			dirBuf = ixb[lists:]
		}
	}
	stride := 8
	if groupWI {
		stride = 12
	}
	universe := b.Rows
	if ref.enc == encDict {
		universe = ref.Count
	}
	if err := bindWordDirChecked(dirBuf, words, lists, wordBytes, stride, universe, ref.enc == encDict, wasVerified, x); err != nil {
		return false, err
	}
	if !wasVerified && b.data != nil && groupWI {
		soundWord.Or(soundBitMask)
	}
	x.b, x.p, x.ctx, x.slot = b, nil, nil, ref.slot
	x.groupLists, x.groupListsOff = groupWI, groupListsOff
	x.lists, x.listsOff = listsBuf, listsOff
	if x.secCount == 0 && groupWI && b.data != nil {
		x.lists = b.part.blocks[groupListsOff+uint64(listsOff) : groupListsOff+uint64(listsOff)+uint64(lists)]
	}

	return true, nil
}

// hasWords reports whether the WordIndex for ref is already open on b.
func (b *Block) hasWords(ref *ColumnRef) bool {
	col := int32(ref.slot - b.slot)
	for _, c := range b.wordCols {
		if c == col {
			return true
		}
	}

	return false
}

// HasSharedWords reports whether the open block carries a shared small-column
// WordIndex.
func (b *Block) HasSharedWords() bool {
	return b.part != nil && b.part.HasSharedWords(b.index)
}

func (b *Block) sharedWordRef() (ColumnRef, bool) {
	if !b.HasSharedWords() {
		return ColumnRef{}, false
	}
	sw := b.part.sharedWords[b.index]

	return ColumnRef{
		PathID:       noPath,
		Kind:         0,
		enc:          encFlat,
		flags:        flagIndexed,
		slot:         b.part.sharedWordSlotBase + uint32(b.index),
		wordDirOff:   sw.dirOff,
		indexDir:     sw.dirLen,
		wordListsOff: sw.listsOff,
		wordListsLen: sw.listsLen,
		index:        sw.dirLen + sw.listsLen,
	}, true
}

// AheadSharedWords advises (local mmap) or pins (remote PartSource) the
// block's shared small-column WordIndex directory (and lists when lists is
// true and the lists section is small enough to fetch whole).
func (b *Block) AheadSharedWords(lists bool) {
	ref, ok := b.sharedWordRef()
	if !ok {
		return
	}
	b.aheadGroupWordDirs(&ref)
	if lists && ref.wordListsLen <= aheadFullIndexListsMax {
		b.aheadGroupWordLists(&ref)
	}
}

// SharedWords returns the block's shared small-column WordIndex, read once
// while the block is open, or nil when the block has none.
func (b *Block) SharedWords() (*WordIndex, error) {
	if b.sharedWordsOpen {
		return &b.sharedWords, nil
	}
	ref, ok := b.sharedWordRef()
	if !ok {
		return nil, nil
	}
	if _, err := b.WordIndex(&ref, &b.sharedWords); err != nil {
		return nil, err
	}
	b.sharedWordsOpen = true

	return &b.sharedWords, nil
}

// Words returns the index of the words of the column of ref, read once
// while the block is open, or nil for a column without one.
func (b *Block) Words(ref *ColumnRef) (*WordIndex, error) {
	if ref.index == 0 || ref.bad {
		return nil, nil
	}
	col := int32(ref.slot - b.slot)
	for k, c := range b.wordCols {
		if c == col {
			return &b.words[k], nil
		}
	}
	k := len(b.wordCols)
	if k == len(b.words) {
		b.words = append(b.words, WordIndex{})
	}
	if _, err := b.WordIndex(ref, &b.words[k]); err != nil {
		return nil, err
	}
	b.wordCols = append(b.wordCols, col)

	return &b.words[k], nil
}

// Entries reports whether the lists range over the entries of a dictionary
// rather than over rows.
func (x *WordIndex) Entries() bool { return x.entries }

// Words returns the number of words that have a list.
func (x *WordIndex) Words() int { return x.n }

// Universe returns the number of values the lists range over: the rows of
// the block for a flat chunk, the entries of a dictionary.
func (x *WordIndex) Universe() int { return x.universe }

// Complete reports whether the directory lists every distinct word of the
// column without omission.
func (x *WordIndex) Complete() bool { return x.complete }

// CanSettlePrefix reports whether the directory alone can settle a prefix
// search for the folded bytes of prefix: either every word is listed, or the
// unlisted-word summary rules out prefix among omitted words.
func (x *WordIndex) CanSettlePrefix(prefix []byte) bool {
	if x.complete {
		return true
	}
	if !x.hasSummary {
		return false
	}
	x.ensureSummary()

	return !x.summary.MayMatchPrefix(prefix)
}

// ListsSize returns the encoded byte size of the lists section.
func (x *WordIndex) ListsSize() int { return int(x.listsLen) }

// ListBytes returns the sum of decoded list byte sizes for words in [lo, hi).
func (x *WordIndex) ListBytes(lo, hi int) int {
	n := 0
	for i := lo; i < hi; i++ {
		n += int(listMetaBytes(binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])))
	}

	return n
}

// FindPrefix returns the half-open range [lo, hi) of listed words whose folded
// bytes start with prefix. When no listed word starts with prefix, lo == hi.
func (x *WordIndex) FindPrefix(prefix []byte) (lo, hi int) {
	if len(prefix) == 0 {
		return 0, x.n
	}
	if len(prefix) > maxWordBytes || x.n == 0 {
		return 0, 0
	}
	lo = x.lowerBound(prefix)
	if lo >= x.n {
		return x.n, x.n
	}
	var first []byte
	if lo%wordBucket == 0 {
		var ok bool
		first, ok = x.first(lo / wordBucket)
		if !ok {
			return 0, 0
		}
	} else {
		first = x.cur
	}
	if !bytes.HasPrefix(first, prefix) {
		return lo, lo
	}
	var buf [maxWordBytes]byte
	n := copy(buf[:], prefix)
	for n > 0 && buf[n-1] == 0xff {
		n--
	}
	if n == 0 {
		return lo, x.n
	}
	buf[n-1]++
	hi = x.lowerBound(buf[:n])
	if hi < lo {
		return lo, lo
	}

	return lo, hi
}

// lowerBound returns the first word index whose bytes are >= target, or x.n
// when every word precedes target. On return, when the result r satisfies
// r < x.n and r%wordBucket != 0, x.cur holds word r.
func (x *WordIndex) lowerBound(target []byte) int {
	buckets := len(x.buckets) / 4
	if buckets == 0 || x.n == 0 {
		return 0
	}
	lo, hi := 0, buckets
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if first, ok := x.first(mid); ok && bytes.Compare(first, target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0
	}
	if lo < buckets {
		if first, ok := x.first(lo); ok && bytes.Equal(first, target) {
			return lo * wordBucket
		}
	}
	k := lo - 1
	at, end := x.bucket(k)
	cur, ok := x.first(k)
	if !ok {
		return x.n
	}
	x.cur = append(x.cur[:0], cur...)
	at += 1 + len(cur)
	limit := min((k+1)*wordBucket, x.n)
	for i := k*wordBucket + 1; i < limit; i++ {
		if at+2 > end {
			return x.n
		}
		shared, more := int(x.words[at]), int(x.words[at+1])
		if shared > len(x.cur) || at+2+more > end {
			return x.n
		}
		x.cur = append(x.cur[:shared], x.words[at+2:at+2+more]...)
		at += 2 + more
		if bytes.Compare(x.cur, target) >= 0 {
			return i
		}
	}

	return limit
}

// HasNonASCIIWord reports whether any listed word in [lo, hi) contains a byte
// >= 0x80. On malformed bucket data it conservatively returns true.
func (x *WordIndex) HasNonASCIIWord(lo, hi int) bool {
	if lo >= hi || lo < 0 || hi > x.n {
		return false
	}
	for k := lo / wordBucket; k*wordBucket < hi; k++ {
		at, end := x.bucket(k)
		cur, ok := x.first(k)
		if !ok {
			return true
		}
		x.cur = append(x.cur[:0], cur...)
		at += 1 + len(cur)
		limit := min((k+1)*wordBucket, hi)
		for i := k * wordBucket; i < limit; i++ {
			if i > k*wordBucket {
				if at+2 > end {
					return true
				}
				shared, more := int(x.words[at]), int(x.words[at+1])
				if shared > len(x.cur) || at+2+more > end {
					return true
				}
				x.cur = append(x.cur[:shared], x.words[at+2:at+2+more]...)
				at += 2 + more
			}
			if i >= lo && hasNonASCII(x.cur) {
				return true
			}
		}
	}

	return false
}

func hasNonASCII(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:])&asciiHigh != 0 {
			return true
		}
	}
	for ; i < len(b); i++ {
		if b[i] >= 0x80 {
			return true
		}
	}

	return false
}

// Find returns the number of word, folded bytes as AppendFolded gives them,
// if it has a list. A directory whose words are not as the writer puts them
// lists none past the fault.
func (x *WordIndex) Find(word []byte) (int, bool) {
	// The last bucket whose first word is not past word.
	lo, hi := 0, len(x.buckets)/4
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if first, ok := x.first(mid); ok && bytes.Compare(first, word) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0, false
	}
	k := lo - 1
	at, end := x.bucket(k)
	cur, ok := x.first(k)
	if !ok {
		return 0, false
	}
	x.cur = append(x.cur[:0], cur...)
	at += 1 + len(cur)
	for i := k * wordBucket; i < min((k+1)*wordBucket, x.n); i++ {
		if i > k*wordBucket {
			if at+2 > end {
				return 0, false
			}
			shared, more := int(x.words[at]), int(x.words[at+1])
			if shared > len(x.cur) || at+2+more > end {
				return 0, false
			}
			x.cur = append(x.cur[:shared], x.words[at+2:at+2+more]...)
			at += 2 + more
		}
		switch c := bytes.Compare(x.cur, word); {
		case c == 0:
			return i, true
		case c > 0:
			return 0, false
		}
	}

	return 0, false
}

// bucket returns where bucket k starts and ends among the words.
func (x *WordIndex) bucket(k int) (at, end int) {
	at, end = int(binary.LittleEndian.Uint32(x.buckets[4*k:])), len(x.words)
	if 4*k+4 < len(x.buckets) {
		end = int(binary.LittleEndian.Uint32(x.buckets[4*k+4:]))
	}

	return at, end
}

// first returns the first word of bucket k.
func (x *WordIndex) first(k int) ([]byte, bool) {
	at, end := x.bucket(k)
	if n := int(x.words[at]); at+1+n <= end {
		return x.words[at+1 : at+1+n], true
	}

	return nil, false
}

// AppendWord appends the bytes of word i to dst.
func (x *WordIndex) AppendWord(i int, dst []byte) []byte {
	k := i / wordBucket
	at, end := x.bucket(k)
	first, ok := x.first(k)
	if !ok {
		return dst
	}
	from := len(dst)
	dst = append(dst, first...)
	at += 1 + len(first)
	for j := k * wordBucket; j < i; j++ {
		if at+2 > end {
			return dst[:from]
		}
		shared, more := int(x.words[at]), int(x.words[at+1])
		if shared > len(dst)-from || at+2+more > end {
			return dst[:from]
		}
		dst = append(dst[:from+shared], x.words[at+2:at+2+more]...)
		at += 2 + more
	}

	return dst
}

// Rows returns the number of rows that hold word i.
func (x *WordIndex) Rows(i int) int {
	return int(binary.LittleEndian.Uint16(x.meta[i*wordEntry:])) + 1
}

// Sections returns the number of independently compressed posting-list
// sections in x (1 for a single monolithic lists blob, 2..16 when partitioned).
func (x *WordIndex) Sections() int {
	if x.secCount == 0 {
		return 1
	}

	return int(x.secCount)
}

// Release releases any memory-budget reservations held by x's decompressed
// scratch buffers.
func (x *WordIndex) Release() {
	x.releaseMem()
	x.b, x.p, x.ctx = nil, nil, nil
	x.words, x.meta, x.wordSec, x.buckets, x.lists, x.summaryBuf = nil, nil, nil, nil, nil, nil
	x.secRaw = [maxListSections + 1][]byte{}
}

func (x *WordIndex) releaseMem() {
	if x.secBudget != nil {
		x.secAcct.ReleaseAll()
		x.secBudget = nil
	}
}

func (x *WordIndex) activeBudget() *mem.Budget {
	if x.b != nil {
		if b := mem.BudgetFrom(x.b.ctx); b != nil {
			return b
		}
		if x.b.part != nil {
			return x.b.part.memBudget
		}

		return nil
	}
	if b := mem.BudgetFrom(x.ctx); b != nil {
		return b
	}
	if x.p != nil {
		return x.p.memBudget
	}

	return nil
}

func (x *WordIndex) accountScratch() error {
	budget := x.activeBudget()
	if budget == nil {
		return nil
	}
	if x.secBudget != budget {
		x.secAcct.Init(budget, "part.word_index")
		x.secBudget = budget
	}
	total := int64(cap(x.decoded) + cap(x.codesBuf) + x.bm.held())
	for k := range int(x.secCount) {
		total += int64(cap(x.secDecoded[k]))
	}

	return x.secAcct.Set(total)
}

// wordSection returns the mini-section index [0..secCount) holding word i.
func (x *WordIndex) wordSection(i int) int {
	return int((x.wordSec[i>>1] >> ((uint(i) & 1) * 4)) & 0x0f)
}

// listSectionAbsSpan returns the part-absolute [off, end) byte span of section k.
func (x *WordIndex) listSectionAbsSpan(k int) (off, end uint64) {
	d := &x.secDescs[k]
	if x.groupLists {
		off = x.groupListsOff + uint64(d.off)
	} else {
		off = uint64(x.b.start) + uint64(x.listsOff) + uint64(d.off)
	}

	return off, off + uint64(d.storedLen)
}

// listSectionSpan returns the block-relative [off, end) byte span of section k
// (only meaningful for inline legacy parts).
func (x *WordIndex) listSectionSpan(k int) (off, end uint32) {
	d := &x.secDescs[k]
	off = x.listsOff + d.off

	return off, off + d.storedLen
}

// buildSectionOffs populates x.offs (intra-section byte offset of every word)
// and each list section's expected rawLen in one linear pass over wordSec and
// meta. Called once per block open on first list access.
func (x *WordIndex) buildSectionOffs() error {
	if x.offsReady {
		return nil
	}
	n := x.n
	nSecs := int(x.secCount)
	offs := grow(x.offs, n)
	var secAt [maxListSections]uint32
	meta, wordSec := x.meta, x.wordSec
	pairs := n >> 1
	for b := range pairs {
		p := wordSec[b]
		s0, s1 := int(p&0x0f), int(p>>4)
		if s0 >= nSecs || s1 >= nSecs {
			return ErrCorrupt
		}
		w := b << 1
		offs[w] = secAt[s0]
		secAt[s0] += listMetaBytes(binary.LittleEndian.Uint16(meta[w*wordEntry+2:]))
		offs[w+1] = secAt[s1]
		secAt[s1] += listMetaBytes(binary.LittleEndian.Uint16(meta[(w+1)*wordEntry+2:]))
	}
	if n&1 != 0 {
		p := wordSec[pairs]
		s := int(p & 0x0f)
		if s >= nSecs || p>>4 != 0 {
			return ErrCorrupt
		}
		offs[n-1] = secAt[s]
		secAt[s] += listMetaBytes(binary.LittleEndian.Uint16(meta[(n-1)*wordEntry+2:]))
	}
	for k := range nSecs {
		x.secDescs[k].rawLen = secAt[k]
	}
	x.offs = offs
	x.offsReady = true

	return nil
}

const (
	listSecCodesBit      = uint32(1) << maxListSections
	listSecMonolithicBit = uint32(1) << (maxListSections + 1)
	listSecsInspectedBit = uint32(1) << 31
)

// HasCodesSection reports whether x stores group codes that row-level posting
// list queries decode alongside matching word lists.
func (x *WordIndex) HasCodesSection() bool {
	return x.groups != 0 && (x.secCount == 0 || x.hasCodesSec)
}

// WordNeedMask returns the mini-section bit for word i (or 1 when x uses a
// monolithic single-section lists blob and word i is not an inline single-row
// entry), and 0 when word i needs no list section read.
func (x *WordIndex) WordNeedMask(i int) uint16 {
	if i < 0 || i >= x.n {
		return 0
	}
	if binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])>>14 == listSingle {
		return 0
	}
	if x.secCount == 0 {
		return 1
	}
	k := x.wordSection(i)
	if k >= int(x.secCount) {
		return 0
	}

	return uint16(1) << uint(k)
}

// RangeNeedMask returns the union of mini-section bits required to read all
// non-singleton posting lists in [lo, hi).
func (x *WordIndex) RangeNeedMask(lo, hi int) uint16 {
	lo, hi = max(lo, 0), min(hi, x.n)
	var mask uint16
	for i := lo; i < hi; i++ {
		mask |= x.WordNeedMask(i)
	}

	return mask
}

// IDsNeedMask returns the union of mini-section bits required to read all
// non-singleton posting lists in ids.
func (x *WordIndex) IDsNeedMask(ids []int) uint16 {
	var mask uint16
	for _, i := range ids {
		mask |= x.WordNeedMask(i)
	}

	return mask
}

// MarkBatchInspected records that cold batch prefetch inspected x's directory
// for the open block so subsequent hot passes skip redundant prefetch checks.
func (x *WordIndex) MarkBatchInspected() {
	if x.b != nil && x.b.data != nil && x.b.part != nil && x.b.part.advisedListSecs != nil {
		x.b.part.advisedListSecs[x.slot].Or(listSecsInspectedBit)
	}
}

// AppendAdvisedSectionSpans marks any not-yet-advised posting-list sections in
// needMask (and the group-codes section when needCodes is true) as advised and
// appends their part-absolute byte ranges to dst for cross-block coalescing.
func (x *WordIndex) AppendAdvisedSectionSpans(dst [][2]uint64, ref *ColumnRef, needMask uint16, needCodes bool) [][2]uint64 {
	b := x.b
	if b == nil || b.noAhead || b.data == nil || b.part == nil || b.part.readAhead == nil {
		return dst
	}
	p := b.part
	var advWord *atomic.Uint32
	var already uint32
	if p.advisedListSecs != nil {
		advWord = &p.advisedListSecs[x.slot]
		already = advWord.Load()
	}
	if x.groupLists {
		g := &p.groups[p.groupOf(b.index)]
		if ref != nil {
			if ci, col := g.findWordCol(ref.PathID, ref.Kind); col != nil {
				if g.wordListsAdvised[ci>>6].Load()&(uint64(1)<<(uint(ci)&63)) != 0 {
					if advWord != nil && already&listSecsInspectedBit == 0 {
						advWord.Or(listSecsInspectedBit)
					}

					return dst
				}
			}
		}
	} else if p.advisedIndex[x.slot>>6].Load()&(uint64(1)<<(x.slot&63)) != 0 {
		if advWord != nil && already&listSecsInspectedBit == 0 {
			advWord.Or(listSecsInspectedBit)
		}

		return dst
	}
	if x.secCount == 0 {
		if (needMask == 0 && !needCodes) || x.listsLen == 0 ||
			(x.listsLen > 16<<10 && bits.OnesCount16(needMask) <= 1 && !needCodes) {
			if advWord != nil && already&listSecsInspectedBit == 0 {
				advWord.Or(listSecsInspectedBit)
			}

			return dst
		}
		if already&listSecMonolithicBit != 0 {
			if advWord != nil && already&listSecsInspectedBit == 0 {
				advWord.Or(listSecsInspectedBit)
			}

			return dst
		}
		if advWord != nil {
			advWord.Or(listSecMonolithicBit | listSecsInspectedBit)
		}
		var off uint64
		if x.groupLists {
			off = x.groupListsOff + uint64(x.listsOff)
		} else {
			off = uint64(b.start) + uint64(x.listsOff)
		}

		return append(dst, [2]uint64{off, off + uint64(x.listsLen)})
	}
	wantCodes := needCodes && x.hasCodesSec && !x.codesLoaded
	needMask &^= x.secLoaded | uint16(already&0xffff)
	if already&listSecCodesBit != 0 {
		wantCodes = false
	}
	newBits := listSecsInspectedBit | uint32(needMask)
	if wantCodes {
		newBits |= listSecCodesBit
	}
	if advWord != nil && (already&newBits) != newBits {
		advWord.Or(newBits)
	}
	for m := needMask; m != 0; m &= m - 1 {
		k := bits.TrailingZeros16(m)
		off, end := x.listSectionAbsSpan(k)
		if end > off {
			dst = append(dst, [2]uint64{off, end})
		}
	}
	if wantCodes {
		off, end := x.listSectionAbsSpan(int(x.secCount))
		if end > off {
			dst = append(dst, [2]uint64{off, end})
		}
	}

	return dst
}

// adviseSections coalesces and prefetches/pins all sections in needMask (plus
// the group-codes section when needCodes is true) in a single batch.
func (x *WordIndex) adviseSections(needMask uint16, needCodes bool) {
	if x.b == nil {
		return
	}
	b := x.b
	if b.noAhead || (b.part.readAhead == nil && (b.data != nil || b.part.source == nil)) {
		return
	}
	if b.data != nil && b.part.advisedListSecs != nil {
		already := b.part.advisedListSecs[x.slot].Load()
		needMask &^= uint16(already & 0xffff)
		if already&listSecCodesBit != 0 {
			needCodes = false
		}
	}
	count := bits.OnesCount16(needMask)
	if needCodes {
		count++
	}
	if count <= 1 {
		return
	}
	if b.data != nil && b.part.advisedListSecs != nil {
		bitsToSet := uint32(needMask)
		if needCodes {
			bitsToSet |= listSecCodesBit
		}
		b.part.advisedListSecs[x.slot].Or(bitsToSet)
	}
	if x.groupLists {
		var stack [maxListSections + 1][2]uint64
		spans := stack[:0]
		for m := needMask; m != 0; m &= m - 1 {
			k := bits.TrailingZeros16(m)
			off, end := x.listSectionAbsSpan(k)
			spans = append(spans, [2]uint64{off, end})
		}
		if needCodes {
			off, end := x.listSectionAbsSpan(int(x.secCount))
			spans = append(spans, [2]uint64{off, end})
		}
		b.advisePartSpans(spans)

		return
	}
	spans := b.spans[:0]
	for m := needMask; m != 0; m &= m - 1 {
		k := bits.TrailingZeros16(m)
		off, end := x.listSectionSpan(k)
		spans = append(spans, [2]uint32{off, end})
	}
	if needCodes {
		off, end := x.listSectionSpan(int(x.secCount))
		spans = append(spans, [2]uint32{off, end})
	}
	b.spans = spans
	b.advise(spans)
}

// readSectionBlob pins (if remote), CRC32C-verifies (at most once via
// soundListSecs), validates the encoded payload's declared raw size against
// wantRaw before allocating, and decompresses section k into dst.
func (x *WordIndex) readSectionBlob(k, wantRaw int, dst *[]byte) error {
	d := &x.secDescs[k]
	var secRaw []byte
	var releaseView func()
	if x.b == nil && x.p == nil {
		if raw := x.secRaw[k]; raw != nil {
			secRaw = raw
		} else if x.lists != nil && uint64(d.off) <= uint64(len(x.lists)) && uint64(d.storedLen) <= uint64(len(x.lists))-uint64(d.off) {
			secRaw = x.lists[d.off : d.off+d.storedLen]
		} else {
			return ErrCorrupt
		}
		if crc32.Checksum(secRaw, castagnoli) != d.crc {
			return ErrCorrupt
		}
	} else if x.b == nil {
		word := &x.p.soundListSecs[x.slot]
		bit := uint32(1) << uint(k)
		absOff := x.groupListsOff + uint64(d.off)
		if x.p.blocks != nil {
			secRaw = x.p.blocks[absOff : absOff+uint64(d.storedLen)]
			if word.Load()&bit == 0 {
				if crc32.Checksum(secRaw, castagnoli) != d.crc {
					return ErrCorrupt
				}
				word.Or(bit)
			}
		} else {
			ctx := x.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			view, err := x.p.source.PinRange(ctx, int64(absOff), int64(d.storedLen))
			if err != nil {
				return err
			}
			if len(view.Data) != int(d.storedLen) {
				view.Release()

				return ErrCorrupt
			}
			if word.Load()&bit == 0 {
				if crc32.Checksum(view.Data, castagnoli) != d.crc {
					view.Release()

					return ErrCorrupt
				}
				word.Or(bit)
			}
			secRaw = view.Data
			releaseView = view.Release
		}
	} else {
		word := &x.b.part.soundListSecs[x.slot]
		bit := uint32(1) << uint(k)
		if x.b.data != nil {
			if x.groupLists {
				absOff := x.groupListsOff + uint64(d.off)
				secRaw = x.b.part.blocks[absOff : absOff+uint64(d.storedLen)]
			} else {
				secRaw = x.lists[d.off : d.off+d.storedLen]
			}
			if word.Load()&bit == 0 {
				if crc32.Checksum(secRaw, castagnoli) != d.crc {
					return ErrCorrupt
				}
				word.Or(bit)
			}
		} else {
			check := func(buf []byte) bool {
				if word.Load()&bit != 0 {
					return true
				}
				if crc32.Checksum(buf, castagnoli) != d.crc {
					return false
				}
				word.Or(bit)

				return true
			}
			var err error
			if x.groupLists {
				secRaw, err = x.b.pinPartChecked(x.groupListsOff+uint64(d.off), uint64(d.storedLen), check)
			} else {
				secRaw, err = x.b.pinChecked(x.listsOff+d.off, d.storedLen, check)
			}
			if err != nil {
				return err
			}
		}
	}
	_, blobLen, declaredRaw, ok := blobSpan(secRaw)
	if !ok || blobLen != len(secRaw) || declaredRaw != uint64(wantRaw) {
		if releaseView != nil {
			releaseView()
		}

		return ErrCorrupt
	}
	if cap(*dst) < wantRaw {
		if budget := x.activeBudget(); budget != nil {
			if err := x.reserveScratchGrowth(budget, wantRaw-cap(*dst)); err != nil {
				if releaseView != nil {
					releaseView()
				}

				return err
			}
		}
	}
	payload, rest, stored, err := readBlob(secRaw, dst)
	if releaseView != nil {
		if err == nil && stored {
			*dst = append((*dst)[:0], payload...)
			stored = false
		}
		releaseView()
	}
	if err != nil || len(rest) != 0 || len(payload) != wantRaw {
		return ErrCorrupt
	}
	if stored {
		*dst = append((*dst)[:0], payload...)
	}

	return x.accountScratch()
}

func (x *WordIndex) reserveScratchGrowth(budget *mem.Budget, growth int) error {
	if x.secBudget != budget {
		x.secAcct.Init(budget, "part.word_index")
		x.secBudget = budget
	}
	total := int64(cap(x.decoded)+cap(x.codesBuf)+x.bm.held()) + int64(growth)
	for k := range int(x.secCount) {
		total += int64(cap(x.secDecoded[k]))
	}

	return x.secAcct.SetNow(total)
}

// loadListSection pins, CRC-checks, and Zstd-decompresses only mini-section k.
func (x *WordIndex) loadListSection(k int) error {
	if x.secLoaded&(uint16(1)<<uint(k)) != 0 {
		return nil
	}
	if err := x.readSectionBlob(k, int(x.secDescs[k].rawLen), &x.secDecoded[k]); err != nil {
		return err
	}
	x.secLoaded |= uint16(1) << uint(k)

	return nil
}

// loadGroupCodes pins, CRC-checks, and decodes the dedicated group-codes
// section of a multi-section grouped WordIndex.
func (x *WordIndex) loadGroupCodes() error {
	if x.codesLoaded {
		return nil
	}
	if !x.hasCodesSec {
		return ErrCorrupt
	}
	wantCodes := (x.universe*int(groupWidth(x.groups)) + 7) / 8
	if err := x.readSectionBlob(int(x.secCount), wantCodes, &x.codesBuf); err != nil {
		return err
	}
	if err := x.readCodesSlice(x.codesBuf); err != nil {
		return err
	}
	x.codesLoaded = true

	return nil
}

// loadLists checks and decompresses the lists section once per block open.
func (x *WordIndex) loadLists() error {
	if x.read {
		return nil
	}
	lists := x.lists
	var releaseView func()
	if x.b == nil && x.p == nil {
		if lists == nil || uint64(len(lists)) != uint64(x.listsLen) {
			return ErrCorrupt
		}
		if !x.listsVerified {
			if crc32.Checksum(lists, castagnoli) != x.listsCRC {
				return ErrCorrupt
			}
			x.listsVerified = true
		}
	} else if x.b == nil {
		word, bit := soundBit(x.p.soundLists, x.slot)
		absOff := x.groupListsOff + uint64(x.listsOff)
		if x.p.blocks != nil {
			if lists == nil && x.listsLen > 0 {
				lists = x.p.blocks[absOff : absOff+uint64(x.listsLen)]
				x.lists = lists
			}
			if word.Load()&bit == 0 {
				if crc32.Checksum(lists, castagnoli) != x.listsCRC {
					return ErrCorrupt
				}
				word.Or(bit)
			}
		} else {
			ctx := x.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			view, err := x.p.source.PinRange(ctx, int64(absOff), int64(x.listsLen))
			if err != nil {
				return err
			}
			if len(view.Data) != int(x.listsLen) {
				view.Release()

				return ErrCorrupt
			}
			if word.Load()&bit == 0 {
				if crc32.Checksum(view.Data, castagnoli) != x.listsCRC {
					view.Release()

					return ErrCorrupt
				}
				word.Or(bit)
			}
			lists = view.Data
			releaseView = view.Release
		}
	} else {
		word, bit := soundBit(x.b.part.soundLists, x.slot)
		if lists == nil && x.listsLen > 0 {
			check := func(buf []byte) bool {
				if word.Load()&bit != 0 {
					return true
				}
				if crc32.Checksum(buf, castagnoli) != x.listsCRC {
					return false
				}
				word.Or(bit)

				return true
			}
			var err error
			if x.groupLists {
				lists, err = x.b.pinPartChecked(x.groupListsOff+uint64(x.listsOff), uint64(x.listsLen), check)
			} else {
				lists, err = x.b.pinChecked(x.listsOff, x.listsLen, check)
			}
			if err != nil {
				return err
			}
			x.lists = lists
		} else if word.Load()&bit == 0 {
			if crc32.Checksum(lists, castagnoli) != x.listsCRC {
				if x.b.data == nil && len(lists) > 0 {
					var fresh []byte
					var err error
					if x.groupLists {
						fresh, err = x.b.pinPartChecked(x.groupListsOff+uint64(x.listsOff), uint64(len(lists)), func(buf []byte) bool {
							return crc32.Checksum(buf, castagnoli) == x.listsCRC
						})
					} else {
						fresh, err = x.b.pinChecked(x.listsOff, uint32(len(lists)), func(buf []byte) bool {
							return crc32.Checksum(buf, castagnoli) == x.listsCRC
						})
					}
					if err != nil {
						return err
					}
					lists = fresh
					x.lists = fresh
				} else {
					return ErrCorrupt
				}
			}
			word.Or(bit)
		}
	}
	payload, _, stored, err := readBlob(lists, &x.decoded)
	if releaseView != nil {
		if err == nil && stored {
			x.decoded = append(x.decoded[:0], payload...)
			stored = false
		}
		releaseView()
	}
	if err != nil {
		return err
	}
	if stored {
		x.decoded = append(x.decoded[:0], payload...)
	}
	if err := x.accountScratch(); err != nil {
		return err
	}
	x.offs = x.offs[:0]
	at := uint32(0)
	for w := 0; w < x.Words(); w++ {
		x.offs = append(x.offs, at)
		at += listMetaBytes(binary.LittleEndian.Uint16(x.meta[w*wordEntry+2:]))
	}
	if x.groups == 0 && int(at) != len(x.decoded) || x.groups != 0 && int(at) > len(x.decoded) {
		return ErrCorrupt
	}
	if x.groups != 0 {
		width := groupWidth(x.groups)
		if len(x.decoded)-int(at) != (x.universe*int(width)+7)/8 {
			return ErrCorrupt
		}
		x.codesOff = int(at)
	}
	x.read = true

	return nil
}

// AppendList appends the values that hold word i, ascending: rows of the
// block for a flat chunk, entries of a dictionary.
func (x *WordIndex) AppendList(i int, dst []uint32) ([]uint32, error) {
	meta := binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])
	if meta>>14 == listSingle {
		if x.secCount > 0 && x.wordSection(i) >= int(x.secCount) {
			return dst, ErrCorrupt
		}
		id := uint32(meta & maxListBytes)
		if x.groups == 0 {
			if int(id) >= x.universe {
				return dst, ErrCorrupt
			}

			return append(dst, id), nil
		}
		if int(id) >= x.groups {
			return dst, ErrCorrupt
		}
		if err := x.ensureGroupCodes(); err != nil {
			return dst, err
		}
		for r, k := range x.codes {
			if k == id {
				dst = append(dst, uint32(r))
			}
		}

		return dst, nil
	}
	var list []byte
	if x.secCount == 0 {
		if err := x.loadLists(); err != nil {
			return dst, err
		}
		list = x.decoded[x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
	} else {
		if err := x.buildSectionOffs(); err != nil {
			return dst, err
		}
		k := x.wordSection(i)
		needMask := uint16(0)
		if x.secLoaded&(uint16(1)<<uint(k)) == 0 {
			needMask = uint16(1) << uint(k)
		}
		needCodes := x.groups != 0 && !x.codesLoaded
		x.adviseSections(needMask, needCodes)
		if err := x.loadListSection(k); err != nil {
			return dst, err
		}
		if needCodes {
			if err := x.loadGroupCodes(); err != nil {
				return dst, err
			}
		}
		list = x.secDecoded[k][x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
	}
	if x.groups == 0 {
		return readList(dst, list, uint16(meta>>14), x.universe)
	}
	if err := x.ensureGroupCodes(); err != nil {
		return dst, err
	}
	var err error
	if x.glist, err = readList(x.glist[:0], list, uint16(meta>>14), x.groups); err != nil {
		return dst, err
	}

	return x.groupRows(dst, x.glist), nil
}

// AppendRange appends the distinct values that hold any word in [lo, hi),
// ascending: rows of the block for a flat chunk, entries of a dictionary.
func (x *WordIndex) AppendRange(lo, hi int, dst []uint32) ([]uint32, error) {
	if lo >= hi {
		return dst, nil
	}
	if hi-lo == 1 {
		return x.AppendList(lo, dst)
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
				return dst, err
			}
		}
	} else {
		var needMask uint16
		if needLists {
			if err := x.buildSectionOffs(); err != nil {
				return dst, err
			}
		}
		for i := lo; i < hi; i++ {
			k := x.wordSection(i)
			if k >= int(x.secCount) {
				return dst, ErrCorrupt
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
				return dst, err
			}
		}
		if needCodes {
			if err := x.loadGroupCodes(); err != nil {
				return dst, err
			}
		}
	}
	if x.groups != 0 {
		if err := x.ensureGroupCodes(); err != nil {
			return dst, err
		}
		member := grow(x.member, (x.groups+63)/64)
		clear(member)
		x.member = member
		for i := lo; i < hi; i++ {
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
	union := vec.Bitmap(grow(x.union, vec.BitmapWords(x.universe)))
	clear(union)
	x.union = union
	for i := lo; i < hi; i++ {
		meta := binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])
		if meta>>14 == listSingle {
			id := uint32(meta & maxListBytes)
			if int(id) >= x.universe {
				return dst, ErrCorrupt
			}
			union[id>>6] |= 1 << (id & 63)

			continue
		}
		var list []byte
		if x.secCount == 0 {
			list = x.decoded[x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
		} else {
			list = x.secDecoded[x.wordSection(i)][x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
		}
		if err := orListBitmap(union, list, uint16(meta>>14), x.universe); err != nil {
			return dst, err
		}
	}

	return union.AppendSet(dst), nil
}

// OrWords sets in dst every value holding any word in ids: rows of the block
// for a flat chunk, entries of a dictionary. dst must hold at least
// vec.BitmapWords(x.Universe()) words; pre-existing bits in dst are preserved.
func (x *WordIndex) OrWords(ids []int, dst vec.Bitmap) error {
	if len(ids) == 0 {
		return nil
	}
	needLists := false
	for _, i := range ids {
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
	}
	if x.groups != 0 {
		if err := x.ensureGroupCodes(); err != nil {
			return err
		}
		member := grow(x.member, (x.groups+63)/64)
		clear(member)
		x.member = member
		for _, i := range ids {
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
	for _, i := range ids {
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

// orListBitmap sets in dst every value of a list in form among universe values.
func orListBitmap(dst []uint64, list []byte, form uint16, universe int) error {
	switch form {
	case listBitmap:
		if len(list) != (universe+7)/8 || universe%8 != 0 && list[len(list)-1]>>(universe%8) != 0 {
			return ErrCorrupt
		}
		b := 0
		for ; b+8 <= len(list); b += 8 {
			dst[b>>3] |= binary.LittleEndian.Uint64(list[b:])
		}
		if b < len(list) {
			var tail uint64
			for k := b; k < len(list); k++ {
				tail |= uint64(list[k]) << (8 * uint(k-b))
			}
			dst[b>>3] |= tail
		}
	case listRuns:
		runs, n := binary.Uvarint(list)
		if n <= 0 {
			return ErrCorrupt
		}
		list = list[n:]
		end := uint64(0)
		for ; runs > 0; runs-- {
			gap, n := binary.Uvarint(list)
			if n <= 0 {
				return ErrCorrupt
			}
			length, m := binary.Uvarint(list[n:])
			if m <= 0 || gap >= uint64(universe) || length >= uint64(universe) || end+gap+length >= uint64(universe) {
				return ErrCorrupt
			}
			list = list[n+m:]
			setBitRun(dst, end+gap, end+gap+length)
			end += gap + length + 1
		}
	case listEF:
		count, n := binary.Uvarint(list)
		if n <= 0 || count > uint64(universe) {
			return ErrCorrupt
		}
		list = list[n:]
		low := efLow(int(count), universe)
		high := int(count) * int(low)
		if len(list)*8 < high+int(count)+universe>>low+1 {
			return ErrCorrupt
		}
		lowMask := (uint64(1) << low) - 1
		i, last := 0, int64(-1)
		byteOff := high >> 3
		firstShift := uint(high & 7)
		for i < int(count) && byteOff < len(list) {
			var w uint64
			if byteOff+8 <= len(list) {
				w = binary.LittleEndian.Uint64(list[byteOff:])
			} else {
				for k := byteOff; k < len(list); k++ {
					w |= uint64(list[k]) << (8 * uint(k-byteOff))
				}
			}
			if firstShift != 0 {
				w &= ^uint64(0) << firstShift
				firstShift = 0
			}
			wordBitBase := byteOff << 3
			for w != 0 && i < int(count) {
				tz := bits.TrailingZeros64(w)
				w &= w - 1
				bucket := (wordBitBase + tz - high) - i
				if bucket > universe>>low {
					return ErrCorrupt
				}
				var lowVal uint32
				if low != 0 {
					b := i * int(low)
					bo := b >> 3
					bs := uint(b & 7)
					if bo+8 <= len(list) {
						lowVal = uint32((binary.LittleEndian.Uint64(list[bo:]) >> bs) & lowMask)
					} else {
						var u uint64
						for k := bo; k < len(list); k++ {
							u |= uint64(list[k]) << (8 * uint(k-bo))
						}
						lowVal = uint32((u >> bs) & lowMask)
					}
				}
				v := uint32(bucket)<<low | lowVal
				if int(v) >= universe || int64(v) <= last {
					return ErrCorrupt
				}
				dst[v>>6] |= 1 << (v & 63)
				last = int64(v)
				i++
			}
			byteOff += 8
		}
		if i != int(count) {
			return ErrCorrupt
		}
	default:
		return ErrCorrupt
	}

	return nil
}

// readList appends the values of a list in form among universe values.
func readList(dst []uint32, list []byte, form uint16, universe int) ([]uint32, error) {
	switch form {
	case listBitmap:
		// The bits past the universe pad its last byte.
		if len(list) != (universe+7)/8 || universe%8 != 0 && list[len(list)-1]>>(universe%8) != 0 {
			return dst, ErrCorrupt
		}
		for b := 0; b+8 <= len(list); b += 8 {
			for w := binary.LittleEndian.Uint64(list[b:]); w != 0; w &= w - 1 {
				dst = append(dst, uint32(8*b+bits.TrailingZeros64(w)))
			}
		}
		for b := len(list) &^ 7; b < len(list); b++ {
			for w := list[b]; w != 0; w &= w - 1 {
				dst = append(dst, uint32(8*b+bits.TrailingZeros8(w)))
			}
		}
	case listRuns:
		runs, n := binary.Uvarint(list)
		if n <= 0 {
			return dst, ErrCorrupt
		}
		list = list[n:]
		end := uint64(0)
		for ; runs > 0; runs-- {
			gap, n := binary.Uvarint(list)
			if n <= 0 {
				return dst, ErrCorrupt
			}
			// Each below the universe, so that their sum cannot wrap.
			length, m := binary.Uvarint(list[n:])
			if m <= 0 || gap >= uint64(universe) || length >= uint64(universe) || end+gap+length >= uint64(universe) {
				return dst, ErrCorrupt
			}
			list = list[n+m:]
			for v := end + gap; v <= end+gap+length; v++ {
				dst = append(dst, uint32(v))
			}
			end += gap + length + 1
		}
	case listEF:
		count, n := binary.Uvarint(list)
		if n <= 0 || count > uint64(universe) {
			return dst, ErrCorrupt
		}
		list = list[n:]
		low := efLow(int(count), universe)
		high := int(count) * int(low)
		if len(list)*8 < high+int(count)+universe>>low+1 {
			return dst, ErrCorrupt
		}
		lowMask := (uint64(1) << low) - 1
		i, last := 0, int64(-1)
		byteOff := high >> 3
		firstShift := uint(high & 7)
		for i < int(count) && byteOff < len(list) {
			var w uint64
			if byteOff+8 <= len(list) {
				w = binary.LittleEndian.Uint64(list[byteOff:])
			} else {
				for k := byteOff; k < len(list); k++ {
					w |= uint64(list[k]) << (8 * uint(k-byteOff))
				}
			}
			if firstShift != 0 {
				w &= ^uint64(0) << firstShift
				firstShift = 0
			}
			wordBitBase := byteOff << 3
			for w != 0 && i < int(count) {
				tz := bits.TrailingZeros64(w)
				w &= w - 1
				bucket := (wordBitBase + tz - high) - i
				if bucket > universe>>low {
					return dst, ErrCorrupt
				}
				var lowVal uint32
				if low != 0 {
					b := i * int(low)
					bo := b >> 3
					bs := uint(b & 7)
					if bo+8 <= len(list) {
						lowVal = uint32((binary.LittleEndian.Uint64(list[bo:]) >> bs) & lowMask)
					} else {
						var u uint64
						for k := bo; k < len(list); k++ {
							u |= uint64(list[k]) << (8 * uint(k-bo))
						}
						lowVal = uint32((u >> bs) & lowMask)
					}
				}
				v := uint32(bucket)<<low | lowVal
				// The values ascend: low bits that do not order a bucket are corrupt.
				if int(v) >= universe || int64(v) <= last {
					return dst, ErrCorrupt
				}
				dst, last = append(dst, v), int64(v)
				i++
			}
			byteOff += 8
		}
		if i != int(count) {
			return dst, ErrCorrupt
		}
	default:
		return dst, ErrCorrupt
	}

	return dst, nil
}

// setBitRun sets inclusive bits [lo, hi] in dst one 64-bit word at a time.
func setBitRun(dst []uint64, lo, hi uint64) {
	wLo, wHi := lo>>6, hi>>6
	loMask := ^uint64(0) << (lo & 63)
	hiMask := ^uint64(0) >> (63 - (hi & 63))
	if wLo == wHi {
		dst[wLo] |= loMask & hiMask

		return
	}
	dst[wLo] |= loMask
	for w := wLo + 1; w < wHi; w++ {
		dst[w] = ^uint64(0)
	}
	dst[wHi] |= hiMask
}
