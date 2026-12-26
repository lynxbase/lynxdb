package part

import (
	"hash/crc32"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// File layout (LXPT v1):
//
//	header   magic "LXPT" (4B), version 1 (4B)
//	blocks   [HOT REGION] each: the presence sections that its sparse columns
//	         share, column chunks (compact BlobChunkHeader + BlobFrameTable for
//	         flagBlob columns); behind the last block of a filter group, the
//	         group's token filters in stripes, followed by contiguous
//	         GroupWordDirs and GroupWordLists runs when IncompatGroupWordIndex
//	         is set
//	blobs    [COLD REGION] contiguous sequence of independently compressed
//	         blob frames for flagBlob columns (optional, IncompatBlobTier; may
//	         alternatively live in an immutable .lxblob sidecar object)
//	zdicts   optional RFC 8878 frame dictionaries, each followed by CRC32C
//	dicts    the dictionaries of the string columns that blocks store as
//	         codes of them (optional, IncompatPartDict)
//	dirs     the column directory of every block
//	recent   optional block holding fields of recent rows from a keyed part
//	footer   tagged TLV section table and section payloads (paths, sort key,
//	         block index, filters, totals, counted values, Zstd time counts,
//	         dictionaries, numeric fallback ranges, recent block, column kinds,
//	         shared small-column word index descriptors, time slices, blob tier,
//	         time folds, Zstd frame dictionaries)
//	trailer  fixed 64-byte trailer (footerOff, footerLen, hotTailOff,
//	         compatFlags, incompatFlags, footerCRC, trailerCRC, trailerLen,
//	         tokenUnicodeVer, dirsCRC, version, magic)
//
// A token's probe reads one cell of a filter, and which n-th of the filter
// holds it depends on the token alone when n divides the filter's cells. A
// group cuts each of its filters into as many pieces as it has stripes and
// stores stripe after stripe, stripe k being piece k of every filter in
// block order, so that one token's probes of the whole group read one
// stripe. The filter blocks, the units of the size of a cell, fill pages of
// filterPage bytes, each behind the checksum of its page, and a group of
// filterAligned bytes or more starts on a page of the file. A block has one
// filter or several, each for a column of its own or for all the columns
// that have none, with as many cells as the stripes of the group it was
// written in.
const (
	fileMagic     = 0x5450584c // "LXPT"
	formatVersion = 1

	headerSize  = 8
	trailerSize = 64
	// rows, min time, max time, block offset, block length, filter group,
	// the first of the block's filters among the part's, the directory's
	// offset among the directories, its length and its checksum; column
	// chunks and filter pages carry their own checksums.
	indexEntrySize = 52
	// path id or noPath for shared string (kind 0) and block numeric
	// (kind KindInt) filters, kind, the power of two of its cells, filter
	// flags (filterPrefix4), a zero byte, filter blocks per stripe, those of
	// the group's earlier filters.
	filterEntrySize = 16
	// offset and length of the group's stripes, and their number.
	groupEntrySize = 20
	// Under IncompatGroupWordIndex, each group entry also records the offset
	// and length of its contiguous GroupWordDirs and GroupWordLists runs.
	groupEntryWordIndexSize = 52
	// A filter page begins with its checksum, in the room of a filter block,
	// and holds pageBlocks filter blocks; a probe verifies the pages it
	// reads and nothing else.
	filterPage = 4096
	pageBlocks = filterPage/tokenfilter.BlockBytes - 1
	// A group of filterStripes stripes takes blocks until their filters
	// reach filterGroupBytes, the most a Tier-0 writer holds, one of fewer
	// stripes until they reach the same share of it, and any at most
	// filterGroupBlocks. Tier-1+ compaction raises the limits to
	// CompactFilterGroupBlocks / CompactFilterGroupBytes so a compacted part
	// carries a single contiguous filter group (<= 192 KiB/stripe at 128
	// stripes, or up to maxFilterStripes stripes if configured > 24 MiB).
	filterGroupBlocks = 128
	filterGroupBytes  = 6 << 20
	filterStripes     = 128
	maxFilterStripes  = 256
	// CompactFilterGroupBlocks and CompactFilterGroupBytes are the filter
	// group limits used by Tier-1+ compaction writers.
	CompactFilterGroupBlocks = 512
	CompactFilterGroupBytes  = 24 << 20
	// A block asks for the largest power of two of stripes that is at most
	// one in filterRounding of the filter blocks of its filters, and at
	// most filterStripes: rounding the cells of a filter to whole blocks
	// then adds less than that share of the block's filters.
	filterRounding = 16
	// Padding a smaller group to a page of the file would cost more than
	// the page that a probe of it may read beyond its own.
	filterAligned = 16 * filterPage
	// filterColumnBytes is the encoded size from which a column of a block
	// gets a filter of its own, so that a search can tell which columns to
	// read; the filter of the other columns holds their tokens. Measured on
	// 1m events in blocks of 16384 rows, a search of every string column
	// for a word that most blocks hold decodes 9% of what it does with one
	// filter a block, and the part is 1.8% larger; from 12 KiB on it is
	// 2.1% larger, and from 32 KiB on the search decodes 11%.
	filterColumnBytes = 16 << 10
	// path id, kind, encoding, flags, extended flags (extFlags), value count,
	// chunk offset, chunk length, chunk checksum, and the offset of the entry's
	// statistics and constant value among those that follow the entries.
	// The chunk of a dictionary column is checked in two pieces, so that the
	// dictionary is read without the codes: its statistics hold the length
	// and the checksum of the chunk up to the codes, and the chunk checksum
	// is that of the codes. The statistics of a sparse column also hold the
	// length and checksum of its presence section (plus its block offset
	// when flagSharedPresence is set; inline encNone and encConst columns
	// reuse the chunk length and checksum), so DecodePresence verifies
	// presence without reading value bytes. The statistics of a paged chunk
	// also hold the length and checksum of its front, the bytes before its
	// pages, and those of an indexed column locate its WordIndex: under
	// IncompatGroupWordIndex, (wordDirOff, wordDirLen, wordListsOff,
	// wordListsLen) relative to its group's GroupWordDirs and GroupWordLists
	// runs; on legacy inline parts, the trailing index's length (and, under
	// CompatIndexDirLen, its directory length) counted in the chunk length
	// and excluded from the chunk checksum.
	dirEntrySize = 28
)

// Column encodings.
const (
	encNone  = 0 // presence only
	encConst = 1 // one value, held in the directory
	encFlat  = 2 // one value per present row
	encDict  = 3 // sorted dictionary and one code per present row
	encTime  = 4 // the time of every row in a coarser unit, whose power of ten is the chunk
	// encTimed strings are numbers kept as integers, against nothing, the
	// row time or the numbers of another column of the block in any form,
	// which decoding them reads.
	encTimed = 5
	// encShared strings are codes of the part's dictionary of the path.
	encShared = 6
	// encSharedResidual strings store heavy hitters as codes 0..H-1 of the
	// part's dictionary (H = d.Len()), mark singleton residual rows with code
	// H, and follow the codes with a compressed string sub-chunk holding only
	// those residual strings in row order.
	encSharedResidual = 7
)

const (
	flagSparse = 1
	// flagCounts marks a dictionary column that holds, after its entries,
	// the number of rows of each.
	flagCounts = 2
	// flagPageFilter marks a paged column whose front ends with an
	// unlisted-token page-mask filter (pagefilter.go), covered by frontCRC.
	flagPageFilter = 4
	// flagPaged marks a string or variant column whose values, or the
	// entries of its dictionary, are a paged section (pages.go).
	flagPaged = 8
	// flagIndexed marks a column whose chunk ends in an index of its words
	// (index.go).
	flagIndexed = 16
	// flagSharedPresence marks a sparse column whose presence lies in a
	// shared section ahead of the block's chunks, located and checksummed by
	// its directory statistics instead of prefixed to its chunk.
	flagSharedPresence = 32
	// flagNoNaN marks a float column whose stored values contain no NaN, so
	// [MinFloat, MaxFloat] bounds every value in the column.
	flagNoNaN = 64
	// flagStringBounds marks a non-constant string column whose directory
	// statistics end with 17 bytes of 8-byte prefix bounds and a hasNumeric bit.
	flagStringBounds = 128
)

// Extended column flags stored in byte 7 of each dirEntry.
const (
	// flagSingleToken marks a non-constant string column whose every non-empty
	// value is a single ASCII token ([0-9a-zA-Z]+), whose directory statistics
	// end with an 8-byte singleTokenMeta word (36-bit folded charMask, 14-bit
	// tokMin, 14-bit tokMax).
	flagSingleToken uint8 = 1 << 0
	// flagSingleTokenLower marks a flagSingleToken column whose every non-empty
	// value contains only lowercase ASCII letters and digits ([0-9a-z]+).
	flagSingleTokenLower uint8 = 1 << 1
	// flagWordRows marks a flat string column without a WordIndex whose chunk
	// ends with sampled token postings (word_rows.go), located by a trailing
	// uvarint suffix length in its directory statistics.
	flagWordRows uint8 = 1 << 2
	// flagBlob marks a flat string or variant column whose payload frames are
	// stored out-of-line in [COLD REGION] (or an external .lxblob sidecar)
	// while its HOT block chunk holds only presence, BlobChunkHeader, and
	// BlobFrameTable (blob_tier.go).
	flagBlob uint8 = 1 << 3
)

// Filter entry flags stored in byte 6 of each filterEntry.
const (
	// FilterPrefix4 marks a string/shared filter that holds MinPrefixLen-byte
	// prefix hashes alongside whole-token hashes.
	FilterPrefix4 uint8 = 1 << 0
	// FilterNgram marks a string/shared filter that holds MinNgramLen-byte
	// canonical token n-gram hashes (or 1-byte canonical character hashes
	// when FilterCharsOnly is also set).
	FilterNgram uint8 = 1 << 1
	// FilterCharsOnly marks a FilterNgram filter whose column exceeded
	// maxColumnNgrams distinct 4-grams and stores 1-byte CharHash values.
	FilterCharsOnly uint8 = 1 << 2

	// NoPath is the sentinel column ID for shared string (Kind 0) and block
	// numeric (vec.KindInt) filters.
	NoPath uint32 = ^uint32(0)

	filterPrefix4   = FilterPrefix4
	filterNgram     = FilterNgram
	filterCharsOnly = FilterCharsOnly
	noPath          = NoPath

	// maxColumnNgrams caps distinct 4-grams per column (or shared filter) in a
	// block before falling back to a 1-byte canonical character filter.
	maxColumnNgrams = 32768
)

// maxCounted is the most entries of a dictionary whose rows are counted.
const maxCounted = 256

// Presence modes of a sparse column.
const (
	presenceBitmap = 0 // one bit per row
	presenceList   = 1 // 16-bit row numbers of the present rows
	presenceHoles  = 2 // 16-bit row numbers of the absent rows
)

// Layouts of the codes of a dictionary column.
const (
	codesPacked = 0 // every code in the bits that the largest code needs
	codesRuns   = 1 // the code and the length of every run of equal codes
)

// TimePath names the column holding each row's timestamp in nanoseconds.
const TimePath = "_time"

const maxDictSize = 1 << 16

var castagnoli = crc32.MakeTable(crc32.Castagnoli)
