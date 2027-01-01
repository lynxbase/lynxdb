package part

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"slices"
	"sort"

	"github.com/cespare/xxhash/v2"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Options configures a Writer.
type Options struct {
	Level Level
	// Codec compresses the bytes of string and variant values that are not
	// dictionary encoded; everything else is small and stays on zstd.
	Codec Codec
	// NoTokenFilter leaves blocks without a token filter.
	NoTokenFilter bool
	// NoNgramFilter leaves blocks without per-block n-gram filters while
	// keeping word, prefix, and numeric token filters.
	NoNgramFilter bool
	// NoWordIndex leaves the large text columns of blocks without lists of
	// their words; their token filters stay.
	NoWordIndex bool
	// NoPacking leaves identifier-like strings to the general codec
	// instead of storing them at a few bits per character.
	NoPacking bool
	// ValueSlack, when positive, lets long string values take a codec that
	// is read several times faster where it makes them larger by at most
	// this many percent.
	ValueSlack int
	// Ordered declares that the rows arrive ordered by their values at the
	// SortKey paths and then by timestamp; the writer records it unchecked.
	Ordered bool
	SortKey []string
	// Stored, when set, tells whether the blocks of a source part of a merge
	// are encoded at this writer's level, so that the merge may take them
	// over as they are stored; unset, those of every part are.
	Stored func(src *Part) bool
	// Dictionary lets the part hold a dictionary of its own for the string
	// columns whose values repeat across its blocks, which then store codes
	// of it: Share and a merge give it one where that pays. Unset, the part
	// has none, and a merge turns the codes of the parts it reads back into
	// strings.
	Dictionary bool
	// MergeBytes is the memory reserved for the range's cursors and output,
	// excluding dictionary plans. Zero leaves it unbounded.
	MergeBytes int64
	// DictionaryBudget lets merges draw dictionary memory from their
	// store's budget. Nil uses the process limit set by SetDictionaryMemory.
	DictionaryBudget MergeBudget
	// Skips holds, for the writers of one store, the columns that one of
	// them found not worth sharing, which the parts they write next leave
	// alone (ShareSkips); nil keeps no such memory from part to part.
	Skips *ShareSkips
	// NoWords names the paths whose strings the token filters leave out.
	// Free-text search does not look at them, and a search of one of them
	// by its path reads its values in every block, which the filters do
	// not tell apart.
	NoWords []string
	// AcquireCore, when set, non-blockingly claims a spare CPU slot from
	// the caller's concurrency gate so block encoding and decoding can use
	// idle cores when fewer range merges are running than cores allow.
	AcquireCore func() (release func(), ok bool)
	// FilterGroupBlocks caps blocks per filter group (default 128; Tier-1+
	// compaction 512).
	FilterGroupBlocks int
	// FilterGroupBytes caps filter payload bytes per group (default 6 MiB;
	// Tier-1+ compaction 24 MiB).
	FilterGroupBytes int
	// RecentRows tracks the 256 newest rows while writing an ordered keyed part
	// and appends the SEC_RECENT block directly in Close.
	RecentRows bool
	// Intermediate marks a merge whose output is a non-final tier that a later
	// merge may re-encode. Blocks whose rows interleaved across multiple runs
	// and sort keys then use a cheaper word-index budget search, while blocks
	// a later merge can copy verbatim keep the full search.
	Intermediate bool
	// DeferredIndexes marks a shallow merge tier whose word indexes, n-gram
	// filters, and dictionaries were intentionally deferred until a higher
	// tier or final compaction rewrites it.
	DeferredIndexes bool
	// BlobTier enables physical hot/cold separation (flagBlob) for large flat
	// string and variant columns, storing compressed payload frames in
	// [COLD REGION] (or an immutable .lxblob sidecar).
	BlobTier bool
	// ZstdDict enables trained cold-frame dictionaries on merges only.
	ZstdDict bool
	// ZstdDictSize is the target dictionary size in bytes (32-112 KiB, default 64 KiB).
	ZstdDictSize int
	// BlobMinAvgBytes overrides DefaultBlobMinAvgBytes (4 KiB) for automatic
	// column promotion to flagBlob. Zero uses the default.
	BlobMinAvgBytes int
	// BlobMinColBytes overrides DefaultBlobMinColBytes (2 MiB) for automatic
	// column promotion to flagBlob. Zero uses the default.
	BlobMinColBytes int
	// BlobPaths names column paths that always promote to flagBlob when flat
	// and non-empty while BlobTier is enabled.
	BlobPaths []string
	// BlobSidecarBytes sets the [COLD REGION] byte size threshold above which
	// Close writes cold frames into an immutable .lxblob sidecar via
	// BlobSidecar. Zero disables sidecar output (inline [COLD REGION]).
	BlobSidecarBytes int64
	// BlobSidecar persists the .lxblob sidecar when BlobSidecarBytes is reached.
	BlobSidecar BlobSidecarSink
	// BlobSpillDir overrides os.TempDir() for temporary cold-blob spill files
	// when staged writer bytes exceed blobWriterSpillBytes (32 MiB).
	BlobSpillDir string
	// PassthroughSidecar optionally names an existing immutable .lxblob sidecar
	// whose cold frames may be retained by reference during copyBlock merges
	// without re-copying bytes.
	PassthroughSidecar *BlobSidecarRef
}

// Writer encodes batches into a part, one block per batch.
type Writer struct {
	bm25 []bm25Loc
	w    io.Writer
	opts Options
	off  uint64
	err  error

	paths []string
	ids   map[string]uint32
	// noWords marks by path id the paths without words, and wordless the
	// column being encoded when it is one of them. singleToken marks a
	// KindString column whose every non-empty value is a single ASCII token.
	noWords     []bool
	colKinds    []uint8
	wordless    bool
	singleToken bool

	index []byte
	dirs  []byte // the column directory of every block
	keys  []byte // first sort key of each block, length-prefixed
	// lastKey is the sort key of the last row written.
	lastKey []byte
	// timeCounts holds the records of every block's rows by bucket of
	// time, length-prefixed; timeRecord and timeBuckets are its scratch.
	timeCounts  []byte
	timeRecord  []byte
	timeBuckets bucketScratch
	// numRanges holds the per-block fallback numeric ranges written to the
	// footer.
	numRanges []byte
	// keyStats holds, per block, the leading key columns its first row
	// shares with the row before it, then the number of distinct key
	// prefixes of every length.
	keyStats []byte
	ks       keyStatScratch
	rows     uint64
	raw      uint64
	minT     int64
	maxT     int64
	// times holds the row times of the block being written.
	times []int64
	// copied counts the blocks taken over from other parts as stored.
	copied int
	// listed counts the blocks whose lists of words the writer built.
	listed int
	// closedGroups holds the layout of every filter group written, and
	// closedGroupCols holds per-group indexed column spans under
	// IncompatGroupWordIndex.
	closedGroups           []closedGroupEntry
	closedGroupCols        []groupWordCol
	sharedWords            []sharedWordLoc
	blockSharedWord        sharedWordLoc
	hasGroupWordIndex      bool
	hasSharedWordIndex     bool
	hasWordSummaryExt      bool
	hasWordSummaryV2       bool
	hasWordGroupCounts     bool
	hasPageFilter          bool
	hasSharedResidual      bool
	hasStringBounds        bool
	hasSingleToken         bool
	hasWordRows            bool
	hasPackedExceptions    bool
	hasBlobTier            bool
	zdicts                 *zdictPlans
	passthroughSidecarUsed bool
	blockBlobBytes         uint64
	blobStage              blobStager
	noCounts               bool
	recent                 *recentTracker
	needsRecentFallback    bool
	groupMem               mergeReservation
	groupMemCapHit         bool
	// filters holds an entry for every filter of the part, the last
	// groupFilters of them for the group being built. That group has
	// grouped blocks, whose filters take stripe filter blocks in every
	// stripe, and stripes stripes; it closes at groupBlocks blocks or at
	// the share of groupBytes of filters that its stripes are of
	// filterStripes. fixedStripes, when set, is the number of stripes of
	// every group that a block does not need another number for.
	filters      []byte
	groupFilters int
	grouped      int
	stripe       uint32
	// order and starts serve closeGroup: the filters of the group by
	// column, and where each begins in filterData.
	order        []int32
	starts       []int
	groupBlocks  int
	groupBytes   int
	stripes      int
	fixedStripes int
	// columnBytes is the encoded size from which a column of a block gets
	// a filter of its own.
	columnBytes int
	// pagedFrom is the raw size from which a column's text goes to pages;
	// tests that weigh other parts of the format raise it. pageBytes is
	// the least raw size of a page, which tests lower to see many pages.
	pagedFrom, pageBytes int
	// pwcMaxBytes overrides the compressed byte cap for SEC_PART_WORD_COUNTS
	// when > 0; 0 uses max(pwcMaxFloorBytes, partBytes/1024).
	pwcMaxBytes int
	// blockRows is the number of rows of the block being written.
	blockRows int
	// verified marks the filter pages of group verifiedGroup, a group of
	// a part being merged, that copyBlock has checked.
	verified      vec.Bitmap
	verifiedGroup *filterGroup
	// trials holds, per path and kind, how the values of a flat column are
	// encoded.
	trials []trial
	// plans holds, by path, the plan of every string column that the part
	// shares, planned of them. dry is set while a column is encoded only to
	// learn its size, which leaves the sums and the tokens as they are.
	plans   map[string]*sharedPlan
	planned int
	dry     bool
	// needMemory covers the input bitmaps held while merging a partial part.
	needMemory mergeReservation
	// shareSeen and shareRuns serve Share.
	shareSeen map[string]struct{}
	shareRuns []valueRun
	// tried holds, by path, the values of a column that a merge found not
	// worth sharing, or did not look at again since a merge before it had:
	// the part says so, and merges leave the column alone until it holds
	// twice as many.
	tried map[string]uint64

	blobs  blobCodec // every section but the values of flat columns
	values blobCodec
	addStr func(s []byte)

	parallelCol                   bool
	fastWordIndex                 bool
	lastTokFrom, lastTokTo        int
	lastNgFrom, lastNgTo          int
	lastNgOverflow                bool
	lastNgChars                   tokenfilter.ByteMask
	lastSharedFilter, lastHasToks bool
	lastSingleToken               bool
	smallMergedOK                 bool
	smallMergedCol                int
	smallMergedPairs              int

	// Close hands the buffers on to the next writer.
	*writerBuffers
}

// trial is the outcome of encoding one column's values in several ways.
type trial struct {
	// left counts the blocks until the ways are compared again.
	left   uint8
	choice uint8
	// wide tells whether identifiers that repeat go into a dictionary of
	// more than half as many entries, and wideLeft counts the blocks until
	// that is compared again with storing them as they are.
	wideLeft uint8
	wide     bool
	// untimed tells that the values could not go into a timed chunk at the
	// last trial and flatSize what they took a value as flat values, in
	// parts of flatScale of a byte; timedLeft counts the blocks until the
	// next trial.
	timedLeft uint8
	untimed   bool
	flatSize  uint16
	// entriesLeft counts the blocks until the dictionary entries that pack
	// are compared again with the general codec, and general tells that
	// the general codec took them at the last comparison.
	entriesLeft uint8
	general     bool
}

// The ways the values of a flat column are encoded.
const (
	valuesFast = iota
	valuesFastest
	valuesLZ4
)

// longValue is the mean length from which values count as text that a scan
// reads in bulk.
const longValue = 32

const (
	// trialEvery is how many blocks pass between two comparisons.
	trialEvery = 16
	// trialMinSize is the size under which values are not worth comparing.
	trialMinSize = 4096
	// wideDictShare bounds what a dictionary of identifiers may cost over
	// the general codec: one part in this many of its size.
	wideDictShare = 16
	// generalShare is the share of the packed size of dictionary entries,
	// one part in this many, that the general codec must save to take them:
	// packing reads a value without the others and finds one by its codes,
	// but it cannot see bytes that repeat across entries, as time-based
	// UUIDs repeat their node and clock. On 10m OTel log events the general
	// codec took the UUIDs of one column in 1.78 MB where packing took
	// 3.00 MB, and random trace ids, which pack to its size, stay packed.
	generalShare = 8
)

// writerBuffers holds what a writer reuses from block to block.
type writerBuffers struct {
	block     []byte
	stats     []byte
	ents      []dirEntry
	e         encodeScratch
	ints      []int64
	dictBytes []byte // the integer codec owns e.tmp
	// valuesPaged and entriesPaged record whether the values of the flat
	// column and the entries of the dictionary written last went to pages.
	valuesPaged, entriesPaged bool
	flatCuts, dictCuts        []int
	flatRaw, flatStored       int
	dictRaw, dictStored       int
	// ix gathers the indexes of the block's large text columns, and small
	// gathers the shared small-column WordIndex of the block.
	ix    indexBuffers
	small smallBuffers
	// wordRows gathers sampled token postings for large flat string columns
	// without a WordIndex in keyed parts.
	wordRows wordRowBuilder
	// counted is set when the dictionary last written holds the rows of
	// its entries, which dictRows then holds too; dictEnd is where its codes
	// begin in the block.
	counted  bool
	dictEnd  int
	dictRows [maxCounted]uint32
	// sums holds, by path, the rows of every string value that all blocks
	// so far count; the copied fields read those of a block copied as stored.
	sums        []pathSum
	copiedBlock Block
	copiedDict  vec.Column
	copiedRows  []uint32
	dict        dictBuilder
	// column holds the tokens of the column being encoded, and tokens
	// those of the block's columns without a filter of their own. The
	// columns of the block that get one have their tokens in tokenKeys, where
	// owned locates them, until the block's filters are built.
	column         tokenfilter.Set
	tokens         tokenfilter.Set
	colNgrams      tokenfilter.NgramCollector
	sharedNgrams   tokenfilter.NgramCollector
	numTokens      tokenfilter.Set
	colNums        tokenfilter.Set
	blockNumRanges [][2]uint64
	hashes         []uint64
	tokenKeys      []uint64
	owned          []ownedTokens
	ngramKeys      []uint64
	ownedNgrams    []ownedNgramFilter
	// filterData holds the filters of the group being built, end to end, and
	// pages the group as it is written.
	filterData []byte
	pages      []byte
	cells      tokenfilter.Scratch
	// timedBuf serves the timed chunks of a block, timedRefs holds the
	// columns of the block that timed columns may follow, and anchorCost
	// the bits of each following each other.
	timedBuf   timedScratch
	timedRefs  []timedRef
	anchorCost []int
	// codes32 and locals32 hold the codes of a shared column of the block,
	// own the columns of the block that are not shared, recoded the chunks
	// of a block copied with other codes; dictw and dictFooter write the
	// dictionaries.
	codes32    []uint32
	locals32   []uint32
	resCodes   []byte
	resData    []byte
	resIdx     []uint32
	copyCol    vec.Column
	own        []*shred.Column
	recoded    []recodedChunk
	dictw      dictWriter
	dictFooter []byte
	// presenceOf holds, by column of the batch being written, the group of
	// the sparse columns of the block that hold values in the same rows,
	// or -1; presenceGroups and presenceKeys serve sharePresence.
	presenceOf     []int32
	presenceGroups []presenceGroup
	presenceKeys   map[presenceKey]int32

	parTasks   []int
	parOrder   []int
	parResults []colEncodeResult

	// Per-block and per-group staging buffers for co-located GroupWordDirs
	// and GroupWordLists written behind each filter group.
	blockWordDirBuf  []byte
	blockWordListBuf []byte
	blockWordEntries []stagedWordIndex
	blockSecLens     []uint32
	groupWordDirBuf  []byte
	groupWordListBuf []byte
	groupWordEntries []stagedWordIndex
	groupSecLens     []uint32
	groupWordOrder   []int32
	groupDirtyBlocks []int32
	groupSecCursor   []int

	// ts accumulates per-block minute time slices for the time-major directory.
	ts timeSliceWriter

	// pwc accumulates part-wide exact word counts for covered KindString columns.
	pwc pwcBuffers

	// intSums accumulates per-block exact 128-bit integer sums for KindInt columns.
	intSums intSumsBuffers

	// Cold blob tier encoding scratch reused across columns and blocks.
	blobTable  BlobFrameTable
	blobRawBuf []byte
	blobParBuf []byte
}

type closedGroupEntry struct {
	off          uint64
	size         uint64
	stripes      uint32
	wordDirsOff  uint64
	wordDirsLen  uint64
	wordListsOff uint64
	wordListsLen uint64
	colsFrom     int
	colsTo       int
}

type stagedWordIndex struct {
	blockIdx      int32
	pathID        uint32
	kind          vec.Kind
	dirPatchOff   uint32
	listsOffPatch uint32
	dirFrom       int
	dirTo         int
	listsFrom     int
	listsTo       int
	secCount      uint8
	hasCodesSec   bool
	secTableOff   uint32
	secLensFrom   int
	finalDirOff   uint32
	finalListsOff uint32
}

// ownedTokens names a column that gets a filter of its own and the end of
// its tokens among those held for the block.
type ownedTokens struct {
	path        uint32
	kind        vec.Kind
	singleToken bool
	end         int
}

// ownedNgramFilter names a column that gets an n-gram filter of its own,
// whether it fell back to 1-byte character hashes, and the end of its hashes
// in ngramKeys.
type ownedNgramFilter struct {
	path      uint32
	kind      vec.Kind
	charsOnly bool
	end       int
}

// maxWriterBytes bounds the block and compression buffers a pooled
// writerBuffers keeps.
const maxWriterBytes = 64 << 20

func resetWriterBuffers(b *writerBuffers, limit int) bool {
	// Directory entries, the indexed columns and the last timed column
	// alias the values of the last batch. Drop dictionary row slices too:
	// they can retain old allocations after ix.entryRows grows.
	clear(b.ents[:cap(b.ents)])
	cols := b.ix.cols[:cap(b.ix.cols)]
	for i := range cols {
		cols[i].col, cols[i].entryRows = nil, nil
	}
	b.timedBuf.values = nil

	clear(b.own[:cap(b.own)])
	clear(b.presenceGroups[:cap(b.presenceGroups)])
	b.small.reset()
	b.small.clearRefs()
	b.wordRows.reset()
	b.ts.clearRefs()
	b.pwc.reset()
	b.intSums.reset()
	b.dictw.w, b.dictw.l = nil, nil

	e := &b.e
	return cap(b.block)+cap(b.stats)+cap(e.tmp)+cap(e.zbuf)+cap(e.pages)+cap(e.pageTable)+cap(e.plane)+
		8*(cap(e.pageSizes)+cap(e.cuts)+cap(e.scaled)+cap(e.dists)+cap(b.parTasks)+cap(b.parOrder))+
		96*cap(b.parResults)+
		cap(b.dictBytes)+cap(b.filterData)+cap(b.pages)+8*(cap(b.tokenKeys)+cap(b.ngramKeys))+
		b.colNgrams.CapBytes()+b.sharedNgrams.CapBytes()+
		cap(b.dictw.pending)+cap(b.dictw.excPayloads)+cap(b.dictw.excPageData)+cap(b.dictw.excPageRaw)+cap(b.dictw.excZbuf)+8*cap(b.dictw.isExc)+
		cap(b.resCodes)+cap(b.resData)+4*cap(b.resIdx)+cap(b.copyCol.Data)+4*cap(b.copyCol.Offsets)+
		cap(b.blockWordDirBuf)+cap(b.blockWordListBuf)+cap(b.groupWordDirBuf)+cap(b.groupWordListBuf)+
		4*(cap(b.blockSecLens)+cap(b.groupSecLens)+cap(b.groupWordOrder)+cap(b.groupDirtyBlocks))+
		8*cap(b.groupSecCursor)+
		80*(cap(b.blockWordEntries)+cap(b.groupWordEntries))+
		b.wordRows.retained()+
		b.ts.capBytes()+
		b.pwc.held()+
		b.intSums.held()+
		cap(b.blobRawBuf)+cap(b.blobParBuf)+
		b.ix.held()+b.small.held() <= limit
}

var writerPool = mem.Pool[writerBuffers]{Reset: func(b *writerBuffers) bool {
	return resetWriterBuffers(b, maxWriterBytes)
}}

// errClosed reports a write to a writer after Close.
var errClosed = errors.New("part: writer is closed")

type dirEntry struct {
	pathID   uint32
	kind     vec.Kind
	enc      uint8
	flags    uint8
	extFlags uint8
	count    int
	off      uint32
	length   uint32
	crc      uint32
	// head and headCRC are, for a dictionary column, the bytes of its chunk
	// up to the codes and their checksum, crc then that of the codes;
	// dictEnd is where the codes begin in the block being built.
	head, headCRC uint32
	dictEnd       int
	// presenceOff, presence and presenceCRC locate and check the presence
	// section of a sparse column: at off for inline presence, or ahead of
	// the block's chunks when flagSharedPresence is set.
	presenceOff, presence, presenceCRC uint32
	// front and frontCRC are, for a column whose text is paged, the bytes of
	// its chunk before the pages and their checksum, which reads of some of
	// the pages, or of the codes alone, check in place of the whole chunk.
	front, frontCRC uint32
	// index is the total WordIndex bytes, indexDir its directory bytes,
	// indexLists its lists bytes, and blockWordIdx is its 1-based index in
	// w.blockWordEntries while the block is being built.
	index           uint32
	indexDir        uint32
	indexLists      uint32
	blockWordIdx    uint32
	minI            int64
	maxI            int64
	sumI            vec.Int128
	minF            float64
	maxF            float64
	minStrPfx       uint64
	maxStrPfx       uint64
	strMeta         uint8
	fold            timestamp.Fold
	canonical       bool
	singleTokenMeta uint64
	wordRows        uint32
	// blobLen holds the compressed cold-region byte length of a flagBlob
	// column for WordIndex budget accounting.
	blobLen uint64
	// constVal aliases batch memory, which outlives the block being built.
	constVal  []byte
	constBits uint64
}

// NewWriter starts a part on w.
func NewWriter(w io.Writer, opts Options) *Writer {
	pw := &Writer{ids: make(map[string]uint32, 64)}
	pw.addStr = pw.hashTokens
	pw.Reset(w, opts)

	return pw
}

// Reset starts another part on w.
func (w *Writer) Reset(out io.Writer, opts Options) {
	if w.writerBuffers == nil {
		w.writerBuffers = writerPool.Get()
	}
	w.w, w.opts, w.off, w.err, w.copied, w.listed = out, opts, 0, nil, 0, 0
	w.bm25 = w.bm25[:0]
	w.fastWordIndex = false
	w.dropPlans()
	w.dry = false
	clear(w.tried)
	clear(w.trials)
	w.ix.scales = w.ix.scales[:0]
	w.small.scale = 1
	w.paths, w.noWords, w.colKinds = w.paths[:0], w.noWords[:0], w.colKinds[:0]
	clear(w.ids)
	w.index, w.dirs, w.keys, w.lastKey, w.keyStats = w.index[:0], w.dirs[:0], w.keys[:0], w.lastKey[:0], w.keyStats[:0]
	w.timeCounts = w.timeCounts[:0]
	w.ts.reset()
	w.pwc.reset()
	w.intSums.reset()
	w.numRanges = w.numRanges[:0]
	w.rows, w.raw, w.minT, w.maxT = 0, 0, 0, 0
	clear(w.sums)
	w.sums = w.sums[:0]
	w.closedGroups, w.closedGroupCols, w.filters, w.filterData = w.closedGroups[:0], w.closedGroupCols[:0], w.filters[:0], w.filterData[:0]
	w.sharedWords = w.sharedWords[:0]
	w.hasGroupWordIndex = false
	w.hasSharedWordIndex = false
	w.hasWordSummaryExt = false
	w.hasWordSummaryV2 = false
	w.hasWordGroupCounts = false
	w.hasPageFilter = false
	w.hasSharedResidual = false
	w.hasStringBounds = false
	w.hasSingleToken = false
	w.hasWordRows = false
	w.hasPackedExceptions = false
	w.hasBlobTier = false
	w.passthroughSidecarUsed = false
	w.blockBlobBytes = 0
	w.blobStage.reset(opts)
	w.blobParBuf = w.blobParBuf[:0]
	w.noCounts = false
	w.needsRecentFallback = false
	if opts.RecentRows && opts.Ordered && len(opts.SortKey) > 0 {
		w.recent = recentTrackerPool.Get()
	}
	w.groupMem.release(w.groupMem.bytes)
	w.groupMem = mergeReservation{budget: opts.DictionaryBudget}
	w.groupMemCapHit = false
	w.resetBlockWordIndexes()
	w.groupWordDirBuf, w.groupWordListBuf = w.groupWordDirBuf[:0], w.groupWordListBuf[:0]
	w.groupWordEntries, w.groupSecLens = w.groupWordEntries[:0], w.groupSecLens[:0]
	w.groupFilters, w.grouped, w.stripe, w.verifiedGroup = 0, 0, 0, nil
	w.groupBlocks, w.groupBytes = opts.FilterGroupBlocks, opts.FilterGroupBytes
	if w.groupBlocks <= 0 {
		w.groupBlocks = filterGroupBlocks
	}
	if w.groupBytes <= 0 {
		w.groupBytes = filterGroupBytes
	}
	w.stripes, w.fixedStripes = 0, 0
	w.columnBytes, w.pagedFrom, w.pageBytes = filterColumnBytes, pagedFrom, pageBytes
	w.pwcMaxBytes = 0
	w.blobs.codec, w.blobs.level = CodecZstd, opts.Level
	w.values.codec, w.values.level = opts.Codec, opts.Level
	w.pathID(TimePath)
	for _, path := range opts.SortKey {
		w.pathID(path)
	}
	var head [headerSize]byte
	binary.LittleEndian.PutUint32(head[0:], fileMagic)
	binary.LittleEndian.PutUint32(head[4:], formatVersion)
	w.write(head[:])
}

func (w *Writer) write(p []byte) {
	if w.err != nil {
		return
	}
	n, err := w.w.Write(p)
	w.off += uint64(n)
	w.err = err
}

func (w *Writer) pathID(path string) uint32 {
	id, ok := w.ids[path]
	if !ok {
		id = uint32(len(w.paths))
		w.paths = append(w.paths, path)
		w.noWords = append(w.noWords, slices.Contains(w.opts.NoWords, path))
		w.colKinds = append(w.colKinds, 0)
		w.ids[path] = id
	}

	return id
}

// WriteBatch appends the rows of b as one block.
func (w *Writer) WriteBatch(b *shred.Batch) error {
	if b.Rows == 0 || w.err != nil {
		return w.err
	}
	rows := b.Rows
	w.blockRows = rows
	w.blockBlobBytes = 0
	w.resetIndexes()
	w.resetBlockWordIndexes()
	w.block = w.block[:0]
	w.ents = w.ents[:0]
	w.tokens.Reset()
	w.sharedNgrams.Reset(maxColumnNgrams)
	w.numTokens.Reset()
	w.blockNumRanges = w.blockNumRanges[:0]
	w.tokenKeys, w.owned = w.tokenKeys[:0], w.owned[:0]
	w.ngramKeys, w.ownedNgrams = w.ngramKeys[:0], w.ownedNgrams[:0]
	w.timedRefs = w.timedRefs[:0]

	minT, maxT := vec.MinMaxInt64(b.Times)
	cols := b.FlatColumns()
	if w.recent != nil {
		if err := w.recent.observeBatch(w, b, int32(len(w.index)/indexEntrySize), maxT); err != nil {
			w.err = err

			return err
		}
	}
	w.sharePresence(cols, rows)
	ent := dirEntry{pathID: 0, kind: vec.KindInt, count: rows}
	start := len(w.block)
	w.encodeInts(&ent, b.Times)
	w.indexInts(&ent, b.Times)
	w.finish(&ent, start)
	w.times = b.Times
	w.findAnchors(w.ownColumns(cols), b.Times)
	if !w.writeColumnsParallel(b, cols, rows) {
		for i, c := range cols {
			if c.Count == 0 {
				continue
			}
			w.encodeColumn(c, rows, w.presenceOf[i])
		}
		// The budget of the indexes is a share of the whole block.
		w.buildIndexes()
	}
	w.reconcileBatchWordCounts(cols)
	// The row times stay ahead of a member at the time path, which lookups
	// of the path would otherwise find instead.
	sort.SliceStable(w.ents, func(i, j int) bool {
		a, b := &w.ents[i], &w.ents[j]
		if a.pathID != b.pathID {
			return a.pathID < b.pathID
		}

		return a.kind < b.kind
	})
	for i := range w.ents {
		w.colKinds[w.ents[i].pathID] |= 1 << w.ents[i].kind
	}

	// The directory is built at the end of the block buffer and moved to
	// the part's directory section, which is written after the last block.
	blockLen := len(w.block)
	w.appendDirectory()
	dir := w.block[blockLen:]

	var entry [indexEntrySize]byte
	binary.LittleEndian.PutUint32(entry[0:], uint32(rows))
	binary.LittleEndian.PutUint64(entry[4:], uint64(minT))
	binary.LittleEndian.PutUint64(entry[12:], uint64(maxT))
	binary.LittleEndian.PutUint32(entry[28:], uint32(blockLen))
	if !w.opts.NoTokenFilter {
		w.filterBlock(entry[:])
	}
	w.appendNumRanges(mergeNumRanges(w.blockNumRanges))
	dirBase := uint32(len(w.dirs))
	blockIdx := int32(len(w.index) / indexEntrySize)
	w.recordBatchIntSums(blockIdx)
	// The block lies behind the group that its filters may have closed.
	binary.LittleEndian.PutUint64(entry[20:], w.off)
	binary.LittleEndian.PutUint32(entry[40:], dirBase)
	binary.LittleEndian.PutUint32(entry[44:], uint32(len(dir)))
	binary.LittleEndian.PutUint32(entry[48:], crc32.Checksum(dir, castagnoli))
	w.index = append(w.index, entry[:]...)
	w.dirs = append(w.dirs, dir...)
	w.block = w.block[:blockLen]
	w.promoteBlockWordIndexes(blockIdx, dirBase)
	if w.opts.Ordered {
		w.e.tmp = appendEdgeKey(w.e.tmp[:0], b, w.opts.SortKey, false)
		w.keys = binary.AppendUvarint(w.keys, uint64(len(w.e.tmp)))
		w.keys = append(w.keys, w.e.tmp...)
		w.appendKeyStats(b, w.e.tmp)
		w.lastKey = appendEdgeKey(w.lastKey[:0], b, w.opts.SortKey, true)
	}
	w.addTimeCounts(uint32(blockIdx), b.Times, minT, maxT)

	if w.rows == 0 || minT < w.minT {
		w.minT = minT
	}
	if w.rows == 0 || maxT > w.maxT {
		w.maxT = maxT
	}
	w.rows += uint64(rows)
	w.raw += uint64(b.Bytes)
	w.write(w.block)
	w.closeGroup(false)

	return w.err
}

// startFilters names in a block's index entry the group being built and the
// first of the block's filters.
func (w *Writer) startFilters(entry []byte, first int) {
	binary.LittleEndian.PutUint32(entry[32:], uint32(len(w.closedGroups)))
	binary.LittleEndian.PutUint32(entry[36:], uint32(first))
	w.grouped++
}

// dictFilterBytes returns the minimum distinct dictionary text bytes for an
// unpaged encDict column (whose decoded rows reach pagedFrom) to get its own
// token filter and WordIndex when its compressed chunk is below columnBytes.
func (w *Writer) dictFilterBytes() int {
	return max(w.columnBytes/16, 1)
}

// filterColumn gives the column whose tokens columnKeys holds, encoded in
// encoded bytes, a filter of its own when it is large, and leaves them to the
// filter of the block's other columns when it is small.
func (w *Writer) filterColumn(path uint32, kind vec.Kind, encoded int, singleToken bool) {
	keys := w.columnKeys()
	if w.parallelCol {
		w.lastTokFrom = len(w.tokenKeys)
		w.tokenKeys = append(w.tokenKeys, keys...)
		w.lastTokTo = len(w.tokenKeys)
		w.lastNgFrom = len(w.ngramKeys)
		w.lastNgOverflow = w.colNgrams.Overflowed()
		w.lastNgChars = w.colNgrams.Chars()
		if !w.opts.NoNgramFilter && !w.lastNgOverflow {
			w.ngramKeys = append(w.ngramKeys, w.colNgrams.Keys()...)
		}
		w.lastNgTo = len(w.ngramKeys)
		w.lastSharedFilter = encoded < w.columnBytes
		w.lastSingleToken = singleToken
		w.lastHasToks = true

		return
	}
	if encoded < w.columnBytes {
		w.tokens.Add(keys)
		if !w.opts.NoNgramFilter {
			w.sharedNgrams.Merge(&w.colNgrams)
		}

		return
	}
	w.tokenKeys = append(w.tokenKeys, keys...)
	w.owned = append(w.owned, ownedTokens{path: path, kind: kind, singleToken: singleToken, end: len(w.tokenKeys)})
	if !w.opts.NoNgramFilter {
		if w.colNgrams.Overflowed() {
			w.ngramKeys = w.colNgrams.Chars().AppendHashes(w.ngramKeys)
			w.ownedNgrams = append(w.ownedNgrams, ownedNgramFilter{path: path, kind: kind, charsOnly: true, end: len(w.ngramKeys)})
		} else {
			w.ngramKeys = append(w.ngramKeys, w.colNgrams.Keys()...)
			w.ownedNgrams = append(w.ownedNgrams, ownedNgramFilter{path: path, kind: kind, end: len(w.ngramKeys)})
		}
	}
}

// filterBlock builds the filters of the block being written from the tokens
// of its columns, in the group being built or, when the block's filters suit
// its stripes badly, in another that it starts, and names them in the
// block's index entry.
func (w *Writer) filterBlock(entry []byte) {
	shared := w.tokens.Keys()
	numKeys := w.numTokens.Keys()
	// A block without string tokens still carries an empty shared string
	// filter when no column has its own filter.
	rest := len(shared) > 0 || len(w.owned) == 0
	var sharedNgramKeys []uint64
	sharedNgramFlags := filterNgram
	if !w.opts.NoNgramFilter && rest {
		if w.sharedNgrams.Overflowed() {
			w.hashes = w.sharedNgrams.Chars().AppendHashes(w.hashes[:0])
			sharedNgramKeys = w.hashes
			sharedNgramFlags |= filterCharsOnly
		} else {
			sharedNgramKeys = w.sharedNgrams.Keys()
		}
	}
	total, start := 0, 0
	if rest {
		total = singleStripe(len(shared), tokenfilter.SharedFalse)
	}
	if len(numKeys) > 0 {
		total += singleStripe(len(numKeys), tokenfilter.SharedFalse)
	}
	for _, o := range w.owned {
		rate := tokenfilter.ColumnFalse
		if o.singleToken {
			rate = tokenfilter.SingleTokenFalse
		}
		total += singleStripe(o.end-start, rate)
		start = o.end
	}
	if !w.opts.NoNgramFilter {
		ngStart := 0
		for _, ng := range w.ownedNgrams {
			total += singleStripe(ng.end-ngStart, tokenfilter.NgramFalse)
			ngStart = ng.end
		}
		if rest {
			total += singleStripe(len(sharedNgramKeys), tokenfilter.NgramFalse)
		}
	}
	// The cells of a filter are a power of two, and so are the stripes
	// that cut them.
	stripes := min(1<<(bits.Len(uint(total/filterRounding|1))-1), w.maxStripes())
	if w.fixedStripes > 0 {
		stripes = 1 << (bits.Len(uint(w.fixedStripes)) - 1)
	}
	if w.grouped > 0 && (stripes > 2*w.stripes || w.stripes > 2*stripes) {
		w.closeGroup(true)
	}
	if w.grouped == 0 {
		w.stripes = stripes
	}
	w.startFilters(entry, len(w.filters)/filterEntrySize)
	start = 0
	for _, o := range w.owned {
		rate := tokenfilter.ColumnFalse
		if o.singleToken {
			rate = tokenfilter.SingleTokenFalse
		}
		w.appendFilter(o.path, o.kind, w.tokenKeys[start:o.end], filterPrefix4, rate)
		start = o.end
	}
	if rest {
		w.appendFilter(noPath, 0, shared, filterPrefix4, tokenfilter.SharedFalse)
	}
	if len(numKeys) > 0 {
		w.appendFilter(noPath, vec.KindInt, numKeys, 0, tokenfilter.SharedFalse)
	}
	if !w.opts.NoNgramFilter {
		ngStart := 0
		for _, ng := range w.ownedNgrams {
			flags := filterNgram
			if ng.charsOnly {
				flags |= filterCharsOnly
			}
			w.appendFilter(ng.path, ng.kind, w.ngramKeys[ngStart:ng.end], flags, tokenfilter.NgramFalse)
			ngStart = ng.end
		}
		if rest {
			w.appendFilter(noPath, 0, sharedNgramKeys, sharedNgramFlags, tokenfilter.NgramFalse)
		}
	}
}

// singleStripe returns the filter blocks of a filter of tokens hashes at
// rate in a group of one stripe.
func singleStripe(tokens int, rate float64) int {
	cells := tokenfilter.Cells(tokens, 1)

	return cells * tokenfilter.Blocks(tokens, cells, rate)
}

// appendFilter adds the filter of keys to the group being built, as that of
// a column of the block being written or with noPath as that of its columns
// that have none (kind 0) or its numeric columns (kind KindInt).
func (w *Writer) appendFilter(path uint32, kind vec.Kind, keys []uint64, flags uint8, rate float64) {
	cells := tokenfilter.Cells(len(keys), w.stripes)
	per := tokenfilter.Blocks(len(keys), cells, rate)
	w.filterData = tokenfilter.AppendFilter(w.filterData, keys, cells, per, &w.cells)
	w.addFilter(path, kind, uint8(bits.TrailingZeros(uint(cells))), cells*per, flags)
}

// addFilter records the filter of 1<<cells cells and blocks filter blocks
// that was appended to w.filterData for the block being written.
func (w *Writer) addFilter(path uint32, kind vec.Kind, cells uint8, blocks int, flags uint8) {
	pieces := uint32(blocks / w.stripes)
	w.filters = binary.LittleEndian.AppendUint32(w.filters, path)
	w.filters = append(w.filters, byte(kind), cells, flags, 0)
	w.filters = binary.LittleEndian.AppendUint32(w.filters, pieces)
	w.filters = binary.LittleEndian.AppendUint32(w.filters, w.stripe)
	w.stripe += pieces
	w.groupFilters++
}

// groupFlush is the size from which closeGroup hands pages on to the file.
const groupFlush = 1 << 20

var filterPad [filterPage]byte

// maxStripes returns the stripe cap for the writer's configured filter group
// byte budget: 128 stripes up to CompactFilterGroupBytes (24 MiB) and 256
// stripes when configured above 24 MiB.
func (w *Writer) maxStripes() int {
	if w.groupBytes > CompactFilterGroupBytes {
		return maxFilterStripes
	}

	return filterStripes
}

func (w *Writer) groupStageBytes() int64 {
	return int64(len(w.filterData) + len(w.groupWordDirBuf) + len(w.groupWordListBuf))
}

func (w *Writer) reserveGroupMem() {
	if w.groupMem.budget == nil {
		return
	}
	need := w.groupStageBytes()
	if need <= w.groupMem.bytes {
		return
	}
	if !w.groupMem.take(need - w.groupMem.bytes) {
		w.groupMemCapHit = true
	}
}

func (w *Writer) groupShouldClose(last bool) bool {
	if w.grouped == 0 {
		return false
	}
	if last || w.grouped >= w.groupBlocks || w.groupMemCapHit {
		return true
	}
	if len(w.filterData) >= w.groupBytes/w.maxStripes()*w.stripes {
		return true
	}
	wordBytes := len(w.groupWordDirBuf) + len(w.groupWordListBuf)
	if len(w.groupWordDirBuf) >= 1<<30 || len(w.groupWordListBuf) >= 1<<30 || wordBytes >= 2*w.groupBytes {
		return true
	}
	if w.opts.MergeBytes > 0 && w.groupStageBytes() >= max(int64(w.groupBytes), w.opts.MergeBytes) {
		return true
	}

	return false
}

// closeGroup writes the filters of the group being built, striped, followed by
// its contiguous GroupWordDirs and GroupWordLists runs, once the group is full
// or, with last set, whatever it holds.
func (w *Writer) closeGroup(last bool) {
	if !w.groupShouldClose(last) {
		return
	}
	blocks := int(w.stripe) * w.stripes
	size := (blocks + (blocks+pageBlocks-1)/pageBlocks) * tokenfilter.BlockBytes
	if size >= filterAligned {
		w.write(filterPad[:-w.off&(filterPage-1)])
	}
	cg := closedGroupEntry{
		off:     w.off,
		size:    uint64(size),
		stripes: uint32(w.stripes),
	}

	entries := w.filters[len(w.filters)-w.groupFilters*filterEntrySize:]
	// In every stripe the pieces of one column's filters lie side by side,
	// block after block, so that looking a token up in a column reads one
	// place of the group and not one per block.
	starts := w.starts[:0]
	for i, at := 0, 0; i < w.groupFilters; i++ {
		starts = append(starts, at)
		at += w.stripes * int(binary.LittleEndian.Uint32(entries[i*filterEntrySize+8:])) * tokenfilter.BlockBytes
	}
	order, _ := orderFilterEntries(entries, w.order[:0])
	w.order, w.starts = order, starts
	pages, placed := w.pages[:0], 0
	for k := 0; k < w.stripes; k++ {
		for _, i := range order {
			piece := int(binary.LittleEndian.Uint32(entries[int(i)*filterEntrySize+8:])) * tokenfilter.BlockBytes
			src := w.filterData[starts[i]+k*piece : starts[i]+(k+1)*piece]
			for len(src) > 0 {
				pages, placed, src = appendFilterPiece(pages, src, placed, groupFlush)
				if len(src) > 0 {
					w.writePages(pages)
					pages = pages[:0]
				}
			}
		}
	}
	w.writePages(pages)
	w.pages = pages[:0]
	w.writeGroupWordIndexes(&cg)
	w.closedGroups = append(w.closedGroups, cg)
	w.filterData, w.groupFilters, w.grouped, w.stripe = w.filterData[:0], 0, 0, 0
	w.groupMem.release(w.groupMem.bytes)
	w.groupMemCapHit = false
}

// orderFilterEntries sorts filter indices 0..n-1 into stripe layout order
// (non-ngram before ngram, then ColumnID, then Kind, preserving block order)
// and patches each entry's cumulative before-block offset in place.
func orderFilterEntries(entries []byte, order []int32) ([]int32, uint32) {
	n := len(entries) / filterEntrySize
	order = order[:0]
	for i := range n {
		order = append(order, int32(i))
	}
	slices.SortStableFunc(order, func(a, b int32) int {
		x, y := entries[int(a)*filterEntrySize:], entries[int(b)*filterEntrySize:]

		return cmp.Or(
			cmp.Compare(x[6]&filterNgram, y[6]&filterNgram),
			cmp.Compare(binary.LittleEndian.Uint32(x), binary.LittleEndian.Uint32(y)),
			cmp.Compare(x[4], y[4]),
		)
	})
	before := uint32(0)
	for _, i := range order {
		e := entries[int(i)*filterEntrySize:]
		binary.LittleEndian.PutUint32(e[12:], before)
		before += binary.LittleEndian.Uint32(e[8:])
	}

	return order, before
}

// appendFilterPiece appends filter blocks from src into CRC-reserved 4 KiB
// filter pages starting at block index placed. When maxPages > 0 and len(pages)
// reaches maxPages at a page boundary, it stops and returns the remaining src.
func appendFilterPiece(pages, src []byte, placed, maxPages int) ([]byte, int, []byte) {
	for len(src) > 0 {
		rem := placed % pageBlocks
		if rem == 0 {
			if maxPages > 0 && len(pages) >= maxPages {
				return pages, placed, src
			}
			pages = append(pages, filterPad[:tokenfilter.BlockBytes]...)
		}
		n := min(len(src), (pageBlocks-rem)*tokenfilter.BlockBytes)
		pages = append(pages, src[:n]...)
		src = src[n:]
		placed += n / tokenfilter.BlockBytes
	}

	return pages, placed, nil
}

// sealFilterPages writes the Castagnoli CRC32C into bytes [0:4] of every
// 4 KiB page (and any trailing partial page) in pages.
func sealFilterPages(pages []byte) {
	for at := 0; at < len(pages); at += filterPage {
		page := pages[at:min(at+filterPage, len(pages))]
		binary.LittleEndian.PutUint32(page, crc32.Checksum(page[4:], castagnoli))
	}
}

// writePages writes filter pages after putting the checksum of each at its
// start.
func (w *Writer) writePages(pages []byte) {
	sealFilterPages(pages)
	w.write(pages)
}

// copies reports whether block i of src can become a block of w as it is
// stored. The level and codec of its sections are not recorded, so a writer
// that asks for the compact level or another codec than the default one
// encodes every block itself, and so does one told that src was written at
// another level. A block that stores columns as codes of the dictionaries of
// src is copied with the codes of w's, when w shares those columns too.
func (w *Writer) copies(src *Part, i int) bool {
	wordIndexMatch := w.opts.NoTokenFilter ||
		(w.opts.NoWordIndex && !src.hasGroupWordIndex()) ||
		(!w.opts.NoWordIndex && (!src.NoWordIndex() || !src.HasStringColumns()))
	return wordIndexMatch &&
		(w.opts.NoTokenFilter || src.hasNgrams == !w.opts.NoNgramFilter) &&
		(!src.HasBlobTier() || w.opts.BlobTier || w.opts.ZstdDict) &&
		w.copyZstdCompatible(src) && w.opts.Codec == CodecZstd &&
		(w.opts.NoTokenFilter || len(src.groups) > 0) && (w.opts.Stored == nil || w.opts.Stored(src)) &&
		((w.planned == 0 && src.dicts == nil) || w.sharesAlike(src, i))
}

// joinGroup makes the group being built one that the filters first to end
// of src can be copied into: one whose stripes cut every filter at cell
// boundaries, into pieces not much larger than they need be.
func (w *Writer) joinGroup(src *Part, first, end int) {
	common := 0
	for f := first; f < end; f++ {
		a := src.filterCells(f)
		for common != 0 {
			a, common = common, a%common
		}
		common = a
	}
	stripes := w.fixedStripes
	if stripes == 0 || common%stripes != 0 {
		for stripes = min(common, w.maxStripes()); common%stripes != 0; stripes-- {
		}
	}
	if w.grouped > 0 && (common%w.stripes != 0 || stripes > 2*w.stripes) {
		w.closeGroup(true)
	}
	if w.grouped == 0 {
		w.stripes = stripes
	}
}

// copyBlock appends block i of src without decoding its columns. pathMap
// holds the id in w of every path of src met so far and noPath for the
// others, and raw is the input size accounted to the block. follows says
// that the block before it in w is block i-1 of src; otherwise the writer's
// last key must be that of its last row, not a bound on it.
func (w *Writer) copyBlock(src *Part, i int, pathMap []uint32, raw int, follows bool) error {
	if w.err != nil {
		return w.err
	}
	e := src.index[i*indexEntrySize:]
	rows, minT, maxT := src.BlockStats(i)
	start := binary.LittleEndian.Uint64(e[20:])
	length := uint64(binary.LittleEndian.Uint32(e[28:]))
	var data []byte
	if src.blocks != nil {
		data = src.blocks[start : start+length]
	} else {
		if src.source == nil {
			return ErrCorrupt
		}
		view, err := src.source.PinRange(context.Background(), int64(start), int64(length))
		if err != nil {
			return err
		}
		if uint64(len(view.Data)) != length {
			view.Release()

			return ErrCorrupt
		}
		defer view.Release()
		data = view.Data
	}
	dir, err := src.directory(i, e)
	if err != nil {
		return err
	}
	n, size := binary.Uvarint(dir)
	if size <= 0 || n > uint64(len(dir)-size)/dirEntrySize {
		return ErrCorrupt
	}
	entries := size + int(n)*dirEntrySize

	w.resetBlockWordIndexes()
	chunks := data
	score := src.bm25Block(i)
	if len(score) > 0 {
		chunks = data[:score[0].off]
	}
	if err := w.copyChunks(src, i, chunks, dir[size:entries], dir[entries:]); err != nil {
		return err
	}
	bmStart := len(w.bm25)
	if err := w.copyBM25(score, data); err != nil {
		return err
	}
	newDir := len(w.block)
	w.block = append(w.block, dir[:entries]...)
	// Path ids are per part, and entries stay ordered by id and kind.
	ents := w.block[newDir+size:]
	stats, err := w.patchCopied(src, ents, dir[entries:], entries)
	if err != nil {
		return err
	}
	dstBlock := int32(len(w.index) / indexEntrySize)
	sorted, prev := true, uint64(0)
	for at := 0; at < len(ents); at += dirEntrySize {
		id := binary.LittleEndian.Uint32(ents[at:])
		if uint64(id) >= uint64(len(pathMap)) {
			return ErrCorrupt
		}
		if pathMap[id] == noPath {
			pathMap[id] = w.pathID(src.paths[id])
		}
	}
	if err := w.copyBlockIntSums(src, i, dstBlock, ents, stats, pathMap); err != nil {
		return err
	}
	for at := 0; at < len(ents); at += dirEntrySize {
		id := binary.LittleEndian.Uint32(ents[at:])
		// Its filters lack the words of the path, which so stays without.
		if src.noWords[id] {
			w.noWords[pathMap[id]] = true
		}
		w.colKinds[pathMap[id]] |= 1 << vec.Kind(ents[at+4])
		if ents[at+6]&flagPageFilter != 0 {
			w.hasPageFilter = true
		}
		if ents[at+6]&flagStringBounds != 0 {
			w.hasStringBounds = true
		}
		if ents[at+7]&flagSingleToken != 0 {
			w.hasSingleToken = true
		}
		if ents[at+7]&flagWordRows != 0 {
			w.hasWordRows = true
		}
		if ents[at+7]&flagBlob != 0 {
			w.hasBlobTier = true
		}
		binary.LittleEndian.PutUint32(ents[at:], pathMap[id])
		key := uint64(pathMap[id])<<8 | uint64(ents[at+4])
		sorted = sorted && key >= prev
		prev = key
	}
	if len(ents) > 0 && src.incompatFlags&IncompatPackedExceptions != 0 {
		w.hasPackedExceptions = true
	}
	for k := bmStart; k < len(w.bm25); k++ {
		srcID := w.bm25[k].path
		if uint64(srcID) >= uint64(len(pathMap)) || pathMap[srcID] == noPath {
			return ErrCorrupt
		}
		w.bm25[k].path = pathMap[srcID]
	}
	for k := range w.blockWordEntries {
		srcID := w.blockWordEntries[k].pathID
		if srcID == noPath {
			continue
		}
		if uint64(srcID) >= uint64(len(pathMap)) || pathMap[srcID] == noPath {
			return ErrCorrupt
		}
		w.blockWordEntries[k].pathID = pathMap[srcID]
	}
	w.observeCopiedWordDirs(ents)
	if !w.opts.NoTokenFilter && src.HasSharedWords(i) {
		if err := w.copySharedWordIndex(src, i); err != nil {
			return err
		}
	}
	if !sorted {
		w.e.tmp = sortEntries(w.e.tmp[:0], ents)
		copy(ents, w.e.tmp)
	}
	w.block = append(w.block, stats...)
	if err := w.sumCopied(src, i, pathMap); err != nil {
		return err
	}

	var entry [indexEntrySize]byte
	if !w.opts.NoTokenFilter {
		g, first, end := src.blockFilters(i)
		w.joinGroup(src, first, end)
		// The pages of the source are checked here because the group
		// being built gets checksums of its own.
		if w.verifiedGroup != g {
			w.verifiedGroup = g
			w.verified = grow(w.verified, vec.BitmapWords(g.pages()))
			clear(w.verified)
		}
		start := len(w.filterData)
		for f := first; f < end; f++ {
			path, ok := binary.LittleEndian.Uint32(src.filters[f*filterEntrySize:]), false
			if w.filterData, ok = src.appendFilter(w.filterData, g, f, w.verified); !ok ||
				(path != noPath && (uint64(path) >= uint64(len(pathMap)) || pathMap[path] == noPath)) {
				w.filterData = w.filterData[:start]

				return ErrCorrupt
			}
		}
		w.startFilters(entry[:], len(w.filters)/filterEntrySize)
		for f := first; f < end; f++ {
			path := binary.LittleEndian.Uint32(src.filters[f*filterEntrySize:])
			if path != noPath {
				path = pathMap[path]
			}
			w.addFilter(path, vec.Kind(src.filters[f*filterEntrySize+4]), src.filters[f*filterEntrySize+5],
				src.filterBlocks(g, f), src.filters[f*filterEntrySize+6])
		}
		w.appendNumRanges(src.blockNumRanges(i))
	} else {
		w.appendNumRanges(nil)
	}
	dirBase := uint32(len(w.dirs))
	blockIdx := int32(len(w.index) / indexEntrySize)
	copy(entry[:20], e[:20])
	binary.LittleEndian.PutUint64(entry[20:], w.off)
	binary.LittleEndian.PutUint32(entry[28:], uint32(newDir))
	binary.LittleEndian.PutUint32(entry[40:], dirBase)
	binary.LittleEndian.PutUint32(entry[44:], uint32(len(w.block)-newDir))
	binary.LittleEndian.PutUint32(entry[48:], crc32.Checksum(w.block[newDir:], castagnoli))
	w.index = append(w.index, entry[:]...)
	w.dirs = append(w.dirs, w.block[newDir:]...)
	w.block = w.block[:newDir]
	w.promoteBlockWordIndexes(blockIdx, dirBase)
	w.keys = binary.AppendUvarint(w.keys, uint64(len(src.firstKeys[i])))
	w.keys = append(w.keys, src.firstKeys[i]...)
	if key := w.opts.SortKey; len(key) > 0 {
		// The statistics of the rows are the block's own; what its first
		// row shares with the row before depends on where it lands.
		shared := 0
		switch {
		case follows:
			shared = src.KeyShared(i)
		case w.rows > 0:
			shared = SharedKeyColumns(w.lastKey, src.firstKeys[i])
		}
		w.keyStats = binary.AppendUvarint(w.keyStats, uint64(shared))
		for d := 1; d <= len(key); d++ {
			w.keyStats = binary.AppendUvarint(w.keyStats, uint64(src.KeyRuns(i, d)))
		}
	}
	w.lastKey = append(w.lastKey[:0], src.upperKey(i)...)
	if err := w.copyTimeCounts(src, i); err != nil {
		return err
	}
	if err := w.copyTimeSliceBlock(src, i, uint32(blockIdx)); err != nil {
		return err
	}
	if w.recent != nil {
		if err := w.recent.observeCopiedBlock(src, i, data, blockIdx, pathMap); err != nil {
			return err
		}
	}

	if w.rows == 0 || minT < w.minT {
		w.minT = minT
	}
	if w.rows == 0 || maxT > w.maxT {
		w.maxT = maxT
	}
	w.rows += uint64(rows)
	w.raw += uint64(raw)
	w.copied++
	w.write(w.block)
	w.closeGroup(false)

	return w.err
}

// sortEntries appends the directory entries in ents to dst ordered by path
// id and kind.
func sortEntries(dst, ents []byte) []byte {
	n := len(ents) / dirEntrySize
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	key := func(i int) uint64 {
		return uint64(binary.LittleEndian.Uint32(ents[i*dirEntrySize:]))<<8 | uint64(ents[i*dirEntrySize+4])
	}
	sort.SliceStable(order, func(a, b int) bool { return key(order[a]) < key(order[b]) })
	for _, i := range order {
		dst = append(dst, ents[i*dirEntrySize:(i+1)*dirEntrySize]...)
	}

	return dst
}

func (w *Writer) finish(ent *dirEntry, start int) {
	ent.off = uint32(start)
	ent.length = uint32(len(w.block) - start)
	codes := start
	if ent.enc == encDict {
		codes = ent.dictEnd
		ent.head, ent.headCRC = uint32(codes-start), crc32.Checksum(w.block[start:codes], castagnoli)
	}
	if ent.extFlags&flagWordRows == 0 {
		ent.crc = crc32.Checksum(w.block[codes:], castagnoli)
	}
	if ent.flags&flagPaged != 0 {
		front := pagesFront(w.block[start:], ent.enc, ent.flags, ent.count)
		ent.front, ent.frontCRC = uint32(front), crc32.Checksum(w.block[start:start+front], castagnoli)
	}
	w.ents = append(w.ents, *ent)
}

// encodeColumn appends the chunk of c; shared is its group among the sparse
// columns of the block, or -1.
func (w *Writer) encodeColumn(c *shred.Column, rows int, shared int32) {
	w.lastHasToks = false
	ent := dirEntry{pathID: w.pathID(c.Path), kind: c.Kind, count: c.Count}
	start := len(w.block)
	if c.Count != rows {
		ent.flags |= flagSparse
		if g := w.sharedPresence(shared); g != nil {
			ent.flags |= flagSharedPresence
			ent.presenceOff, ent.presence, ent.presenceCRC = g.at, g.size, g.crc
		} else {
			w.appendPresence(c, rows)
			ent.presence = uint32(len(w.block) - start)
			ent.presenceCRC = crc32.Checksum(w.block[start:], castagnoli)
		}
	}
	if !w.parallelCol {
		w.pathSum(ent.pathID).values += uint64(c.Count)
		if c.Kind != vec.KindString && c.Kind != vec.KindVariant {
			w.noSum(ent.pathID)
		}
	}
	switch c.Kind {
	case vec.KindNull:
		ent.enc = encNone
	case vec.KindBool:
		w.encodeBools(&ent, c.Bools)
	case vec.KindInt:
		if power, ok := timeUnit(c.Ints, w.times); ok {
			// The member that the row times were taken from.
			ent.enc = encTime
			ent.minI, ent.maxI = vec.MinMaxInt64(c.Ints)
			ent.sumI = vec.SumInt128(c.Ints)
			w.block = append(w.block, power)
		} else {
			w.encodeInts(&ent, c.Ints)
		}
		if !w.parallelCol {
			w.indexInts(&ent, c.Ints)
		}
	case vec.KindFloat:
		w.encodeFloats(&ent, c.Floats)
		if !w.parallelCol {
			w.indexFloats(&ent, c.Floats)
		}
	case vec.KindString, vec.KindVariant:
		sp := w.sharedPlan(c.Path)
		if c.Kind == vec.KindString && ent.pathID != 0 {
			if sp != nil && sp.merged {
				ent.fold = sp.fold
			} else {
				ent.fold, ent.canonical = c.TimeFold(w.times)
			}
			sum := w.pathSum(ent.pathID)
			sum.fold = sum.fold.Intersect(ent.fold)
		}
		w.column.Reset()
		w.colNgrams.Reset(maxColumnNgrams)
		w.wordless = w.noWords[ent.pathID]
		size := 0
		pairs := len(w.ix.pairTokens)
		var stAcc singleTokenAcc
		if c.Kind == vec.KindString && (sp == nil || !sp.merged) {
			stAcc = scanSingleTokenColumn(c)
		}
		w.singleToken = stAcc.ok()
		collectSmall := !w.wordless && w.collectsSmall()
		collected := !w.singleToken && (sp == nil || c.Kind != vec.KindString || sp.tentative) && (w.collects(c) || collectSmall)
		w.ix.collecting, w.ix.idKind = collected, 0
		w.smallMergedOK = false
		w.collectWords()
		isShared := false
		if sp == nil || c.Kind != vec.KindString || !w.encodeShared(&ent, c, sp) {
			w.encodeBytes(&ent, c)
			stAcc.apply(&ent)
			if ent.enc == encFlat && w.valuesPaged || ent.enc == encDict && w.entriesPaged {
				ent.flags |= flagPaged
			}
			if ent.enc == encFlat && w.wordRows.used > 0 {
				w.block = w.wordRows.appendTo(w.block, start, &ent)
			}
			if ent.flags&flagPaged != 0 || ent.extFlags&flagBlob != 0 || (ent.enc == encDict && (len(w.dictBytes) >= w.dictFilterBytes() || !w.counted)) {
				size = len(c.Data)
			}
		} else {
			isShared = true
			if !sp.merged {
				stAcc.apply(&ent)
			}
			// A false answer of the filter costs the strings of the
			// column, which lie all over the dictionary of the part, not
			// the codes that the block holds of them: the column gets a
			// filter of its own where the strings in the block would.
			size = c.Count * sp.layout.stride
		}
		encoded := max(size, len(w.block)-start)
		if !w.opts.NoTokenFilter && !w.wordless {
			w.filterColumn(ent.pathID, c.Kind, encoded, ent.extFlags&flagSingleToken != 0)
		}
		idKind := w.ix.idKind
		singleTok := w.singleToken
		w.wordless, w.singleToken, w.ix.collecting = false, false, false
		w.finish(&ent, start)
		if encoded >= w.columnBytes {
			if collected {
				w.indexed(c, pairs, encoded)
			}
			if w.smallMergedOK {
				w.small.cols = w.small.cols[:w.smallMergedCol]
				w.small.pairToks = w.small.pairToks[:w.smallMergedPairs]
				w.small.pairIDs = w.small.pairIDs[:w.smallMergedPairs]
				w.smallMergedOK = false
			}
		} else if collectSmall {
			switch {
			case isShared:
				if w.smallMergedOK {
					sc := &w.small.cols[w.smallMergedCol]
					sc.length = ent.length
					w.small.textBytes += int(ent.length)
					w.small.rawBytes += sc.rawBytes
					w.smallMergedOK = false
				} else if singleTok {
					w.addSmallSingleToken(c, &ent, 1)
				} else {
					w.addSmallFlatDirect(c, ent.length)
				}
				if collected {
					w.ix.pairTokens, w.ix.pairIDs, w.ix.words = w.ix.pairTokens[:pairs], w.ix.pairIDs[:pairs], w.ix.words[:w.ix.wordsFrom]
				}
			case collected:
				w.addSmallFromCollected(c, &ent, pairs, idKind)
			default:
				w.addSmallSingleToken(c, &ent, idKind)
			}
		} else if collected {
			w.ix.pairTokens, w.ix.pairIDs, w.ix.words = w.ix.pairTokens[:pairs], w.ix.pairIDs[:pairs], w.ix.words[:w.ix.wordsFrom]
		}

		return
	}
	w.finish(&ent, start)
}

func (w *Writer) appendPresence(c *shred.Column, rows int) {
	w.e.tmp = w.e.tmp[:0]
	switch absent := rows - c.Count; {
	case 2*c.Count < (rows+7)/8:
		for i := 0; i < c.Count; i++ {
			r := c.Row(i)
			w.e.tmp = append(w.e.tmp, byte(r), byte(r>>8))
		}
		w.block = append(w.block, presenceList)
	case 2*absent < (rows+7)/8:
		next := 0
		for i := 0; i <= c.Count; i++ {
			r := rows
			if i < c.Count {
				r = c.Row(i)
			}
			for ; next < r; next++ {
				w.e.tmp = append(w.e.tmp, byte(next), byte(next>>8))
			}
			next = r + 1
		}
		w.block = append(w.block, presenceHoles)
	default:
		w.e.tmp = append(w.e.tmp, make([]byte, (rows+7)/8)...)
		for i := 0; i < c.Count; i++ {
			r := c.Row(i)
			w.e.tmp[r>>3] |= 1 << (uint(r) & 7)
		}
		w.block = append(w.block, presenceBitmap)
	}
	w.block = w.blobs.appendBlob(w.block, w.e.tmp, &w.e.zbuf)
}

// presenceKey tells apart most sparse columns of a block whose rows differ:
// the number of their values and three of their rows.
type presenceKey struct {
	count, first, middle, last int
}

// presenceGroup is the sparse columns of a block that hold values in the
// same rows, n of them, the first being col; their presence section lies at
// at in the block when they share it, with checksum crc, and next is the
// group of the same key after this one, or -1.
type presenceGroup struct {
	col           *shred.Column
	n             int
	at, size, crc uint32
	shared        bool
	next          int32
}

// sharePresence groups the sparse columns of cols that hold values in the
// same rows, and starts the block with the presence section of every group
// whose columns take fewer bytes sharing it than each holding a copy; all
// attributes of one source of events tend to come and go together.
func (w *Writer) sharePresence(cols []*shred.Column, rows int) {
	if w.presenceKeys == nil {
		w.presenceKeys = make(map[presenceKey]int32)
	}
	clear(w.presenceKeys)
	groups := w.presenceGroups[:0]
	w.presenceOf = w.presenceOf[:0]
	for _, c := range cols {
		g := int32(-1)
		if c.Count > 0 && c.Count < rows {
			key := presenceKey{c.Count, c.Row(0), c.Row(c.Count / 2), c.Row(c.Count - 1)}
			first, seen := w.presenceKeys[key]
			if !seen {
				first = -1
			}
			for g = first; g >= 0 && !samePresence(groups[g].col, c); g = groups[g].next {
			}
			if g < 0 {
				g = int32(len(groups))
				groups = append(groups, presenceGroup{col: c, next: first})
				w.presenceKeys[key] = g
			}
			groups[g].n++
		}
		w.presenceOf = append(w.presenceOf, g)
	}
	for i := range groups {
		g := &groups[i]
		if g.n < 2 {
			continue
		}
		at := len(w.block)
		w.appendPresence(g.col, rows)
		// A column that shares the section records its block offset, length
		// and checksum in its directory statistics instead of repeating the
		// section inline.
		size := len(w.block) - at
		ref := uvarintLen(uint64(at)) + uvarintLen(uint64(size)) + 4
		if size+g.n*ref >= g.n*size {
			w.block = w.block[:at]

			continue
		}
		g.at, g.size, g.crc, g.shared = uint32(at), uint32(size), crc32.Checksum(w.block[at:], castagnoli), true
	}
	w.presenceGroups = groups
}

// sharedPresence returns the group g when its columns share their presence
// section, and nil otherwise.
func (w *Writer) sharedPresence(g int32) *presenceGroup {
	if g < 0 || !w.presenceGroups[g].shared {
		return nil
	}

	return &w.presenceGroups[g]
}

// samePresence reports whether a and b, which hold as many values, hold
// them in the same rows.
func samePresence(a, b *shred.Column) bool {
	if a.Sparse && b.Sparse {
		return slices.Equal(a.RowIDs[:a.Count], b.RowIDs[:b.Count])
	}
	for i := 0; i < a.Count; i++ {
		if a.Row(i) != b.Row(i) {
			return false
		}
	}

	return true
}

func (w *Writer) encodeBools(ent *dirEntry, vals []uint8) {
	same := true
	for _, v := range vals[1:] {
		if v != vals[0] {
			same = false

			break
		}
	}
	if same {
		ent.enc = encConst
		ent.constVal = vals[:1]

		return
	}
	ent.enc = encFlat
	w.e.tmp = append(w.e.tmp[:0], make([]byte, (len(vals)+7)/8)...)
	for i, v := range vals {
		w.e.tmp[i>>3] |= v << (uint(i) & 7)
	}
	w.block = w.blobs.appendBlob(w.block, w.e.tmp, &w.e.zbuf)
}

// timeUnits holds the nanoseconds of the units that a time is given in, by
// their power of ten.
var timeUnits = [...]int64{0: 1, 3: 1e3, 6: 1e6, 9: 1e9}

// timeUnit reports whether vals, one for every row, are the times of the
// rows in one coarser unit, and that unit's power of ten in nanoseconds.
// Columns that all hold one value stay constants.
func timeUnit(vals, times []int64) (power byte, ok bool) {
	if len(vals) != len(times) || vals[0] == 0 || times[0]%vals[0] != 0 {
		return 0, false
	}
	unit := times[0] / vals[0]
	for power = 0; int(power) < len(timeUnits) && timeUnits[power] != unit; power++ {
	}
	if int(power) == len(timeUnits) || unit == 0 {
		return 0, false
	}
	same := true
	for i, v := range vals {
		if times[i]%unit != 0 || times[i]/unit != v {
			return 0, false
		}
		same = same && v == vals[0]
	}

	return power, !same
}

func (w *Writer) encodeInts(ent *dirEntry, vals []int64) {
	ent.minI, ent.maxI = vec.MinMaxInt64(vals)
	if ent.minI == ent.maxI {
		ent.enc = encConst
		ent.sumI = mulInt64ToInt128(ent.minI, uint64(len(vals)))

		return
	}
	ent.sumI = vec.SumInt128(vals)
	ent.enc = encFlat
	w.block = appendInts(w.block, vals, &w.blobs, &w.e)
}

func (w *Writer) encodeFloats(ent *dirEntry, vals []float64) {
	same := true
	hasNaN := false
	ent.minF, ent.maxF = math.Inf(1), math.Inf(-1)
	first := math.Float64bits(vals[0])
	for _, v := range vals {
		if math.Float64bits(v) != first {
			same = false
		}
		if v != v {
			hasNaN = true

			continue
		}
		if v < ent.minF {
			ent.minF = v
		}
		if v > ent.maxF {
			ent.maxF = v
		}
	}
	if !hasNaN {
		ent.flags |= flagNoNaN
	}
	if same {
		ent.enc = encConst
		ent.constBits = first

		return
	}
	ent.enc = encFlat
	w.e.tmp = w.e.tmp[:0]
	for _, v := range vals {
		w.e.tmp = binary.LittleEndian.AppendUint64(w.e.tmp, math.Float64bits(v))
	}
	w.block = w.blobs.appendBlob(w.block, w.e.tmp, &w.e.zbuf)
}

func (w *Writer) tokenize(kind vec.Kind, val []byte) {
	if w.opts.NoTokenFilter || w.dry || w.wordless {
		return
	}
	if kind == vec.KindVariant {
		variant.ForEachString(val, w.addStr)
	} else {
		w.hashTokens(val)
	}
	w.ix.id++
}

func (w *Writer) encodePromotedBlob(ent *dirEntry, c *shred.Column) {
	w.noSum(ent.pathID)
	ent.enc = encFlat
	w.ix.id, w.ix.idKind = 0, 1
	if c.Kind == vec.KindString {
		var acc strBoundsAcc
		for i := 0; i < c.Count; i++ {
			val := c.Bytes(i)
			acc.add(val)
			w.tokenize(c.Kind, val)
		}
		acc.apply(ent)
	} else {
		for i := 0; i < c.Count; i++ {
			w.tokenize(c.Kind, c.Bytes(i))
		}
	}
	w.encodeBlobColumn(ent, c)
}

func (w *Writer) encodeBytes(ent *dirEntry, c *shred.Column) {
	w.valuesPaged, w.entriesPaged = false, false
	w.wordRows.reset()
	distinct, ok := w.dict.build(c, false)
	if ok && distinct == 1 {
		ent.enc = encConst
		ent.constVal = c.Bytes(0)
		w.tokenize(c.Kind, ent.constVal)
		if c.Kind == vec.KindString {
			w.sum(ent.pathID, ent.constVal, uint64(c.Count))
		} else {
			w.noSum(ent.pathID)
		}

		return
	}
	if ok && w.encodeDict(c, distinct) {
		w.asDict(ent, c)
		w.setDictStringBounds(ent, c)
		w.tokenizeEntries(c)

		return
	}
	// Identifiers, strings of one length (or modal length with few outliers) or
	// empty, pack: as they are when few of them repeat, and as a dictionary when
	// more do and that costs little more than the general codec, which reads
	// several times slower.
	stride, lenOutliers := 0, 0
	if w.packs(c.Kind) && c.Count >= minPackedStrings {
		stride, lenOutliers = packStrideInfo(c)
	}
	slot := int(ent.pathID)*kindSlots + int(c.Kind)
	lone := stride > 0 && w.dict.fewRepeats(c)
	if stride > 0 && !lone {
		for len(w.trials) <= slot {
			w.trials = append(w.trials, trial{})
		}
		tr := &w.trials[slot]
		if tr.wideLeft == 0 {
			tr.wideLeft, tr.wide = trialEvery, false
			start := len(w.block)
			prevExc := w.hasPackedExceptions
			if distinct, ok := w.dict.build(c, true); ok && w.encodeDict(c, distinct) {
				dict := len(w.block)
				w.appendFlat(slot, c, 0, 0)
				if flat := len(w.block) - dict; (dict-start)*wideDictShare <= flat*(wideDictShare+1) {
					tr.wide, w.block = true, w.block[:dict]
					w.asDict(ent, c)
				} else {
					w.hasPackedExceptions = prevExc
					if w.promotesToBlob(c) {
						// Discard both trial encodings before writing the HOT header.
						w.block = w.block[:start]
						w.valuesPaged, w.entriesPaged = false, false
						w.encodePromotedBlob(ent, c)

						return
					}
					ent.enc, w.block = encFlat, w.block[:start+copy(w.block[start:], w.block[dict:])]
					w.sumEach(ent.pathID, c)
				}
				w.setDictStringBounds(ent, c)
				// The entries are all the values there are.
				w.tokenizeEntries(c)

				return
			}
			w.hasPackedExceptions = prevExc
		} else if tr.wideLeft--; tr.wide {
			if distinct, ok := w.dict.build(c, true); ok && w.encodeDict(c, distinct) {
				w.asDict(ent, c)
				w.setDictStringBounds(ent, c)
				w.tokenizeEntries(c)

				return
			}
		}
	}
	if w.promotesToBlob(c) {
		w.encodePromotedBlob(ent, c)

		return
	}
	if ent.fold.Valid() && !w.sums[ent.pathID].off && tooManyStamps(c) {
		w.noSum(ent.pathID)
	} else {
		w.sumEach(ent.pathID, c)
	}
	ent.enc = encFlat
	w.ix.id, w.ix.idKind = 0, 1
	if !w.dry && w.opts.NoWordIndex && !w.opts.DeferredIndexes && !w.opts.NoTokenFilter && !w.wordless && !w.singleToken &&
		len(w.opts.SortKey) > 0 && c.Kind == vec.KindString && stride <= 0 && len(c.Data) >= wordRowsMinBytes {
		w.wordRows.sample(c)
	}
	if c.Kind == vec.KindString {
		var acc strBoundsAcc
		if w.wordRows.used != 0 {
			for i := 0; i < c.Count; i++ {
				val := c.Bytes(i)
				acc.add(val)
				w.tokenize(c.Kind, val)
				w.wordRows.add(c.Row(i), w.hashes)
			}
		} else {
			for i := 0; i < c.Count; i++ {
				val := c.Bytes(i)
				acc.add(val)
				w.tokenize(c.Kind, val)
			}
		}
		acc.apply(ent)
	} else {
		for i := 0; i < c.Count; i++ {
			w.tokenize(c.Kind, c.Bytes(i))
		}
	}
	if !lone {
		stride, lenOutliers = 0, 0
	}
	if ent.canonical && c.Count >= minTimed && w.packs(c.Kind) {
		if power, ok := ent.fold.DecimalPower(); ok {
			ent.enc = encTimed
			w.block = appendFoldedStamp(w.block, power, c.End(c.Count-1), c.Count)
			return
		}
	}
	if w.appendTimedOrFlat(slot, c, stride, lenOutliers) {
		ent.enc = encTimed
	}
}

func (w *Writer) setDictStringBounds(ent *dirEntry, c *shred.Column) {
	if c.Kind != vec.KindString || ent.enc == encConst || len(w.dict.order) == 0 {
		return
	}
	d := &w.dict
	minP := MakeStrPrefix(c.Bytes(int(d.first[d.order[0]])))
	maxP := MakeStrPrefix(c.Bytes(int(d.first[d.order[len(d.order)-1]])))
	hasNum := false
	for _, entry := range d.order {
		if IsNumericText(c.Bytes(int(d.first[entry]))) {
			hasNum = true

			break
		}
	}
	ent.flags |= flagStringBounds
	ent.minStrPfx = minP.Prefix
	ent.maxStrPfx = maxP.Prefix
	ent.strMeta = packStrMeta(minP.Tag, maxP.Tag, hasNum)
}

// appendTimedOrFlat appends the values of the column as a timed chunk when
// that is the smaller form and as flat values otherwise, and reports which.
// The forms are compared every trialEvery blocks, and in between the one
// that won is taken when it can be.
func (w *Writer) appendTimedOrFlat(slot int, c *shred.Column, stride, lenOutliers int) bool {
	if !w.packs(c.Kind) || c.Count < minTimed {
		w.appendFlat(slot, c, stride, lenOutliers)

		return false
	}
	for len(w.trials) <= slot {
		w.trials = append(w.trials, trial{})
	}
	tr := &w.trials[slot]
	start := len(w.block)
	if tr.timedLeft > 0 {
		// Between trials a timed chunk is kept when it takes fewer bytes a
		// value than the flat values did at the last trial.
		tr.timedLeft--
		if !tr.untimed && w.appendTimed(c, w.times) {
			if size := len(w.block) - start; size*flatScale < c.Count*int(tr.flatSize) {
				return true
			}
			w.block = w.block[:start]
		}
		w.appendFlat(slot, c, stride, lenOutliers)

		return false
	}
	tr.timedLeft, tr.untimed = trialEvery, false
	if !w.appendTimed(c, w.times) {
		tr.untimed = true
		w.appendFlat(slot, c, stride, lenOutliers)

		return false
	}
	timed := len(w.block)
	prevExc := w.hasPackedExceptions
	w.appendFlat(slot, c, stride, lenOutliers)
	flat := len(w.block) - timed
	tr.flatSize = uint16(min(flat*flatScale/c.Count+1, 1<<16-1))
	if timed-start <= flat {
		w.hasPackedExceptions = prevExc
		w.block = w.block[:timed]

		return true
	}
	w.block = w.block[:start+copy(w.block[start:], w.block[timed:])]

	return false
}

// flatScale is the unit of trial.flatSize, a part of a byte.
const flatScale = 64

// appendFlat appends the values of the column one after another, packed
// when stride, their modal length, is set and packing suits them.
func (w *Writer) appendFlat(slot int, c *shred.Column, stride, lenOutliers int) {
	w.ints = grow(w.ints, c.Count)
	var prev uint64
	for i := range w.ints {
		end := c.End(i)
		w.ints[i] = int64(end - prev)
		prev = end
	}
	w.block = appendInts(w.block, w.ints, &w.blobs, &w.e)
	data := c.Data[:c.DataEnd()]
	w.valuesPaged = false
	// Values that repeat are left to the general codec, which finds the
	// repeats; packing cannot.
	if stride > 0 {
		if out, packed, usedExc := w.values.appendPackedBlobWithLens(w.block, data, w.ints, stride, lenOutliers, &w.e.zbuf); packed {
			w.block = out
			if usedExc && !w.dry {
				w.hasPackedExceptions = true
			}

			return
		}
	}
	w.valuesPaged = w.pagesText(c.Kind, len(data))
	dataStart := len(w.block)
	w.appendValues(slot, data, c.Count)
	if w.valuesPaged {
		w.flatCuts = append(w.flatCuts[:0], w.e.cuts...)
		w.flatRaw = len(data)
		w.flatStored = len(w.block) - dataStart
	}
}

// pagesText reports whether the text of a column of kind, raw bytes long,
// goes to pages: that of a large multi-token column whose tokens a filter holds.
func (w *Writer) pagesText(kind vec.Kind, raw int) bool {
	return (kind == vec.KindString || kind == vec.KindVariant) && raw >= w.pagedFrom &&
		!w.opts.NoTokenFilter && !w.wordless && !w.singleToken
}

// appendText appends data, the values of the lengths in w.ints, as one
// section, or as a paged section when paged is set.
func (w *Writer) appendText(bc *blobCodec, dst, data []byte, paged bool) []byte {
	if !paged {
		return bc.appendBlob(dst, data, &w.e.zbuf)
	}
	w.e.cuts = pageCuts(w.e.cuts[:0], w.ints, w.pageBytes)

	return bc.appendPagesParallel(dst, data, w.ints, w.e.cuts, &w.e, w.opts.AcquireCore)
}

// asDict marks the column of ent as the dictionary that encodeDict wrote.
func (w *Writer) asDict(ent *dirEntry, c *shred.Column) {
	ent.enc, ent.dictEnd = encDict, w.dictEnd
	if w.counted {
		ent.flags |= flagCounts
	}
	if !w.counted || c.Kind != vec.KindString {
		w.noSum(ent.pathID)

		return
	}
	for at, entry := range w.dict.order {
		w.sum(ent.pathID, c.Bytes(int(w.dict.first[entry])), uint64(w.dictRows[at]))
	}
}

// pathSum counts the rows of each string value at one path: held of the
// path's values are counted, and off is set once some cannot be.
type pathSum struct {
	fold         timestamp.Fold
	off          bool
	index        map[string]int
	rows         []uint64
	bytes        int
	held, values uint64
}

// maxCountedBytes bounds the values of one path that a footer holds.
const maxCountedBytes = 1 << 16

func (w *Writer) pathSum(pathID uint32) *pathSum {
	for len(w.sums) <= int(pathID) {
		w.sums = append(w.sums, pathSum{})
	}

	return &w.sums[pathID]
}

// sumCopied adds what block i of src counts to the sums of its paths.
func (w *Writer) sumCopied(src *Part, i int, pathMap []uint32) error {
	b := &w.copiedBlock
	if err := src.OpenBlock(i, b); err != nil {
		return err
	}
	defer b.Release()
	pwcTrack := !w.opts.NoWordIndex && !w.opts.NoTokenFilter
	pwcGen := uint32(len(w.index)/indexEntrySize) + 1
	refs := b.Columns()
	for j := range refs {
		ref := &refs[j]
		id := pathMap[ref.PathID]
		sum := w.pathSum(id)
		sum.values += uint64(ref.Count)
		if ref.Kind == vec.KindString {
			// Copied blocks stay in their source partition. Intersect the
			// source proof using its ID before collecting under the new ID.
			sum.fold = sum.fold.Intersect(src.TimeFold(ref.PathID))
		}
		decodedCounts := false
		decodedCol := false
		switch {
		case ref.Kind != vec.KindString:
			w.noSum(id)
		case ref.Const():
			w.sum(id, ref.ConstBytes(), uint64(ref.Count))
		case ref.Counted() && !w.pathSum(id).off:
			rows, err := b.DecodeCounts(ref, &w.copiedDict, w.copiedRows[:0])
			if err != nil {
				return err
			}
			w.copiedRows = rows
			decodedCounts = true
			for entry, n := range rows {
				w.sum(id, w.copiedDict.DictValue(entry), uint64(n))
			}
		case ref.Blob():
			w.noSum(id)
		case (ref.enc == encFlat || ref.enc == encTimed) && !w.pathSum(id).off:
			col := &w.copiedDict
			if err := b.Decode(ref, col); err != nil {
				return err
			}
			decodedCol = true
			for row := 0; row < col.Rows && !w.sums[id].off; row++ {
				if col.IsValid(row) {
					w.sum(id, col.Bytes(row), 1)
				}
			}
		default:
			w.noSum(id)
		}
		if pwcTrack && ref.Kind == vec.KindString && ref.Count > 0 && !w.noWords[id] && !w.pwcIsCovered(id, pwcGen) {
			w.observeCopiedUnindexedRef(b, ref, id, decodedCounts, decodedCol)
		}
	}

	return nil
}

// sumEach adds the values of a column that stores each of them.
func (w *Writer) sumEach(pathID uint32, c *shred.Column) {
	if w.dry || w.noCounts {
		return
	}
	if c.Kind != vec.KindString {
		w.noSum(pathID)

		return
	}
	w.pathSum(pathID)
	for i := 0; i < c.Count && !w.sums[pathID].off; i++ {
		w.sum(pathID, c.Bytes(i), 1)
	}
}

// sum adds rows that hold value at a path.
func (w *Writer) sum(pathID uint32, value []byte, rows uint64) {
	if w.dry || w.noCounts {
		return
	}
	s := w.pathSum(pathID)
	if s.off {
		return
	}
	at, ok := s.index[string(value)]
	if !ok {
		if s.bytes += len(value); len(s.rows) == maxCounted || s.bytes > maxCountedBytes {
			w.noSum(pathID)

			return
		}
		if s.index == nil {
			s.index = make(map[string]int)
		}
		at = len(s.rows)
		s.index[string(value)] = at
		s.rows = append(s.rows, 0)
	}
	s.rows[at] += rows
	s.held += rows
}

// noSum tells that a block holds values at a path that are not counted.
func (w *Writer) noSum(pathID uint32) {
	if w.dry || w.noCounts {
		return
	}
	s := w.pathSum(pathID)
	if s.off {
		return
	}
	s.off, s.index, s.rows = true, nil, nil
}

// counts reports whether the sums of a path cover every value it holds.
func (s *pathSum) counts() bool {
	return !s.off && len(s.rows) > 0 && s.held == s.values
}

// tokenizeEntries adds the tokens of the entries of the dictionary that
// the builder holds.
func (w *Writer) tokenizeEntries(c *shred.Column) {
	w.ix.id, w.ix.idKind = 0, 2
	for _, entry := range w.dict.order {
		w.tokenize(c.Kind, c.Bytes(int(w.dict.first[entry])))
	}
}

// encodeDict appends the column as the dictionary that the builder holds,
// and reports whether it did: a dictionary of more than half as many
// entries as values pays off only packed.
func (w *Writer) encodeDict(c *shred.Column, distinct int) bool {
	d := &w.dict
	mark := len(w.block)
	w.block = binary.AppendUvarint(w.block, uint64(distinct))
	w.ints = w.ints[:0]
	w.dictBytes = w.dictBytes[:0]
	for _, entry := range d.order {
		val := c.Bytes(int(d.first[entry]))
		w.ints = append(w.ints, int64(len(val)))
		w.dictBytes = append(w.dictBytes, val...)
	}
	w.block = appendInts(w.block, w.ints, &w.blobs, &w.e)
	out, packed, coded := w.block, false, false
	if w.packs(c.Kind) {
		if stride, _, lenOutliers := modalLength(w.ints); stride > 0 {
			out, packed, coded = w.appendEntries(c, stride, lenOutliers)
		}
	}
	w.entriesPaged = false
	if !packed {
		if distinct > c.Count/2 {
			w.block = w.block[:mark]

			return false
		}
		// Entries that the general codec took on a trial are rewritten in
		// pages when they are large text.
		if w.entriesPaged = w.pagesText(c.Kind, len(w.dictBytes)); !coded || w.entriesPaged {
			before := len(w.block)
			out = w.appendText(&w.blobs, w.block, w.dictBytes, w.entriesPaged)
			if w.entriesPaged {
				w.dictCuts = append(w.dictCuts[:0], w.e.cuts...)
				w.dictRaw = len(w.dictBytes)
				w.dictStored = len(out) - before
			}
		}
	}
	w.block = out
	// A dictionary of few entries says how many rows hold each, which
	// answers a count by the column without its codes.
	if w.counted = distinct <= maxCounted; w.counted {
		rows := w.dictRows[:distinct]
		clear(rows)
		for _, code := range d.codes {
			rows[d.rank[code]]++
		}
		for _, n := range rows {
			w.block = binary.AppendUvarint(w.block, uint64(n))
		}
	}
	w.dictEnd = len(w.block)

	// Codes stay out of the general codec so that reading them costs a few
	// shifts per row; runs take over when they halve the packed size.
	width := uint(bits.Len(uint(distinct - 1)))
	limit := packedSize(len(d.codes), width) / 2
	w.e.tmp = w.e.tmp[:0]
	for i := 0; i < len(d.codes) && len(w.e.tmp) < limit; {
		run := 1
		for i+run < len(d.codes) && d.codes[i+run] == d.codes[i] {
			run++
		}
		w.e.tmp = binary.AppendUvarint(w.e.tmp, uint64(d.rank[d.codes[i]]))
		w.e.tmp = binary.AppendUvarint(w.e.tmp, uint64(run))
		i += run
	}
	if len(w.e.tmp) < limit {
		w.block = append(append(w.block, codesRuns), w.e.tmp...)

		return true
	}
	w.block = appendPacked(append(w.block, codesPacked), d.codes, d.rank, width)

	return true
}

// appendEntries appends the entries of the dictionary being written, of
// the strings of c, packed when they are stride long or empty and packing
// them takes more than a few parts in generalShare over the general codec,
// and reports whether it packed them, and coded when it appended them
// through the general codec. The forms are compared every trialEvery blocks
// of the column, and in between the one that won is taken; entries of fewer
// than trialMinSize bytes pack whenever they can.
func (w *Writer) appendEntries(c *shred.Column, stride, lenOutliers int) (out []byte, packed, coded bool) {
	if len(w.dictBytes) < trialMinSize {
		var usedExc bool
		out, packed, usedExc = w.blobs.appendPackedBlobWithLens(w.block, w.dictBytes, w.ints, stride, lenOutliers, &w.e.zbuf)
		if packed && usedExc && !w.dry {
			w.hasPackedExceptions = true
		}

		return out, packed, false
	}
	slot := int(w.pathID(c.Path))*kindSlots + int(c.Kind)
	for len(w.trials) <= slot {
		w.trials = append(w.trials, trial{})
	}
	tr := &w.trials[slot]
	if tr.entriesLeft > 0 {
		tr.entriesLeft--
		if !tr.general {
			var usedExc bool
			out, packed, usedExc = w.blobs.appendPackedBlobWithLens(w.block, w.dictBytes, w.ints, stride, lenOutliers, &w.e.zbuf)
			if packed && usedExc {
				w.hasPackedExceptions = true
			}
		}

		return out, packed, false
	}
	tr.entriesLeft, tr.general = trialEvery, false
	var usedExc bool
	out, packed, usedExc = w.blobs.appendPackedBlobWithLens(w.block, w.dictBytes, w.ints, stride, lenOutliers, &w.e.zbuf)
	if !packed {
		return out, false, false
	}
	start, at := len(w.block), len(out)
	out = w.blobs.appendBlob(out, w.dictBytes, &w.e.zbuf)
	if general := len(out) - at; general*generalShare > (at-start)*(generalShare-1) {
		if usedExc && !w.dry {
			w.hasPackedExceptions = true
		}

		return out[:at], true, false
	}
	tr.general = true

	return out[:start+copy(out[start:], out[at:])], false, true
}

// packs reports whether strings of kind may be stored as packed sections.
func (w *Writer) packs(kind vec.Kind) bool {
	return kind == vec.KindString && !w.opts.NoPacking && w.opts.Codec == CodecZstd
}

// appendValues appends the count values of the flat column at slot, laid
// end to end in data, as a section. At LevelFast a column is encoded at
// LevelFastest for as long as that gave it no larger a section the last
// time both were tried: values with little to match, such as hashes, come
// out smaller and in half the time. With ValueSlack set, long values that
// the general codec shrinks little go to the codec that reads several times
// faster, when that costs at most the given share of their size.
func (w *Writer) appendValues(slot int, data []byte, count int) {
	bc := &w.values
	if bc.codec != CodecZstd || bc.level != LevelFast || len(data) < trialMinSize {
		w.block = w.appendText(bc, w.block, data, w.valuesPaged)

		return
	}
	for len(w.trials) <= slot {
		w.trials = append(w.trials, trial{})
	}
	tr := &w.trials[slot]
	start := len(w.block)
	if tr.left == 0 {
		w.block = w.appendText(bc, w.block, data, w.valuesPaged)
		fast := len(w.block)
		bc.level = LevelFastest
		w.block = w.appendText(bc, w.block, data, w.valuesPaged)
		bc.level = LevelFast
		fastest := len(w.block)
		tr.left, tr.choice = trialEvery, valuesFast
		from, to := start, fast
		if fastest-fast <= fast-start {
			tr.choice, from, to = valuesFastest, fast, fastest
		}
		if slack := w.opts.ValueSlack; slack > 0 && len(data) >= longValue*count {
			bc.codec = CodecLZ4
			w.block = w.appendText(bc, w.block, data, w.valuesPaged)
			bc.codec = CodecZstd
			if lz := len(w.block) - fastest; lz*100 <= (to-from)*(100+slack) {
				tr.choice, from, to = valuesLZ4, fastest, len(w.block)
			}
		}
		w.block = w.block[:start+copy(w.block[start:], w.block[from:to])]

		return
	}
	tr.left--
	switch tr.choice {
	case valuesFastest:
		bc.level = LevelFastest
	case valuesLZ4:
		bc.codec = CodecLZ4
	}
	w.block = w.appendText(bc, w.block, data, w.valuesPaged)
	bc.codec, bc.level = CodecZstd, LevelFast
}

// appendDirectory writes the entries at a fixed size so that a reader can
// find one column without decoding the others, then what varies in size.
func (w *Writer) appendDirectory() {
	dirEntriesEnd := uvarintLen(uint64(len(w.ents))) + len(w.ents)*dirEntrySize
	w.block = binary.AppendUvarint(w.block, uint64(len(w.ents)))
	w.stats = w.stats[:0]
	for i := range w.ents {
		e := &w.ents[i]
		w.block = binary.LittleEndian.AppendUint32(w.block, e.pathID)
		w.block = append(w.block, byte(e.kind), e.enc, e.flags, e.extFlags)
		w.block = binary.LittleEndian.AppendUint32(w.block, uint32(e.count))
		w.block = binary.LittleEndian.AppendUint32(w.block, e.off)
		w.block = binary.LittleEndian.AppendUint32(w.block, e.length)
		w.block = binary.LittleEndian.AppendUint32(w.block, e.crc)
		w.block = binary.LittleEndian.AppendUint32(w.block, uint32(len(w.stats)))
		switch e.kind {
		case vec.KindInt:
			w.stats = binary.AppendUvarint(w.stats, zigzag(e.minI))
			w.stats = binary.AppendUvarint(w.stats, zigzag(e.maxI))
		case vec.KindFloat:
			w.stats = binary.LittleEndian.AppendUint64(w.stats, math.Float64bits(e.minF))
			w.stats = binary.LittleEndian.AppendUint64(w.stats, math.Float64bits(e.maxF))
		}
		if e.flags&flagSparse != 0 {
			switch {
			case e.flags&flagSharedPresence != 0:
				w.stats = binary.AppendUvarint(w.stats, uint64(e.presenceOff))
				w.stats = binary.AppendUvarint(w.stats, uint64(e.presence))
				w.stats = binary.LittleEndian.AppendUint32(w.stats, e.presenceCRC)
			case e.enc != encNone && e.enc != encConst:
				w.stats = binary.AppendUvarint(w.stats, uint64(e.presence))
				w.stats = binary.LittleEndian.AppendUint32(w.stats, e.presenceCRC)
			}
		}
		if e.enc == encDict {
			w.stats = binary.AppendUvarint(w.stats, uint64(e.head))
			w.stats = binary.LittleEndian.AppendUint32(w.stats, e.headCRC)
		}
		if e.flags&flagPaged != 0 {
			w.stats = binary.AppendUvarint(w.stats, uint64(e.front))
			w.stats = binary.LittleEndian.AppendUint32(w.stats, e.frontCRC)
		}
		if e.flags&flagIndexed != 0 {
			se := &w.blockWordEntries[e.blockWordIdx-1]
			se.dirPatchOff = uint32(dirEntriesEnd + len(w.stats))
			w.stats = binary.LittleEndian.AppendUint32(w.stats, 0)
			w.stats = binary.AppendUvarint(w.stats, uint64(e.indexDir))
			se.listsOffPatch = uint32(dirEntriesEnd + len(w.stats))
			w.stats = binary.LittleEndian.AppendUint32(w.stats, 0)
			w.stats = binary.AppendUvarint(w.stats, uint64(e.indexLists))
		}
		switch {
		case e.enc != encConst || e.kind == vec.KindInt:
		case e.kind == vec.KindFloat:
			w.stats = binary.AppendUvarint(w.stats, 8)
			w.stats = binary.LittleEndian.AppendUint64(w.stats, e.constBits)
		default:
			w.stats = binary.AppendUvarint(w.stats, uint64(len(e.constVal)))
			w.stats = append(w.stats, e.constVal...)
		}
		if e.flags&flagStringBounds != 0 {
			w.hasStringBounds = true
			w.stats = binary.LittleEndian.AppendUint64(w.stats, e.minStrPfx)
			w.stats = binary.LittleEndian.AppendUint64(w.stats, e.maxStrPfx)
			w.stats = append(w.stats, e.strMeta)
		}
		if e.extFlags&flagSingleToken != 0 {
			w.hasSingleToken = true
			w.stats = binary.LittleEndian.AppendUint64(w.stats, e.singleTokenMeta)
		}
		if e.extFlags&flagWordRows != 0 {
			w.hasWordRows = true
			w.stats = binary.AppendUvarint(w.stats, uint64(e.wordRows))
		}
	}
	w.block = append(w.block, w.stats...)
}

// keyStatScratch resolves, for every row of a block and every sort key path,
// the kind of the row's value and its position in the column of that kind.
type keyStatScratch struct {
	kinds []uint8
	vals  []uint32
	cols  []*shred.Column
	diff  []int
}

// same reports whether rows r-1 and r of a block of rows rows hold equal
// values at key path d.
func (s *keyStatScratch) same(d, rows, r int) bool {
	at := d*rows + r
	kind := vec.Kind(s.kinds[at])
	if kind != vec.Kind(s.kinds[at-1]) {
		return false
	}
	if kind <= vec.KindNull {
		return true
	}
	c := s.cols[d*int(vec.KindVariant)+int(vec.KindVariant-kind)]
	i, j := int(s.vals[at-1]), int(s.vals[at])
	switch kind {
	case vec.KindBool:
		return c.Bools[i] == c.Bools[j]
	case vec.KindInt:
		return c.Ints[i] == c.Ints[j]
	case vec.KindFloat:
		return keyFloat(c.Floats[i]) == keyFloat(c.Floats[j])
	}

	return string(c.Bytes(i)) == string(c.Bytes(j))
}

// appendKeyStats records the key statistics of the block of b, whose first
// row has the encoded sort key first.
func (w *Writer) appendKeyStats(b *shred.Batch, first []byte) {
	key := w.opts.SortKey
	if len(key) == 0 {
		return
	}
	shared := 0
	if w.rows > 0 {
		shared = SharedKeyColumns(w.lastKey, first)
	}
	w.keyStats = binary.AppendUvarint(w.keyStats, uint64(shared))
	s, rows := &w.ks, b.Rows
	s.kinds, s.vals = grow(s.kinds, len(key)*rows), grow(s.vals, len(key)*rows)
	clear(s.kinds)
	s.cols = s.cols[:0]
	for d, path := range key {
		kinds, vals := s.kinds[d*rows:(d+1)*rows], s.vals[d*rows:(d+1)*rows]
		// A row's key value is the one of the lowest kind it holds at the
		// path, so lower kinds overwrite higher ones.
		for kind := vec.KindVariant; kind >= vec.KindNull; kind-- {
			c := b.Lookup(path, kind)
			s.cols = append(s.cols, c)
			if c == nil {
				continue
			}
			for i := 0; i < c.Count; i++ {
				r := c.Row(i)
				kinds[r], vals[r] = uint8(kind), uint32(i)
			}
		}
	}
	// diff[d] counts the rows whose key first differs from the row before
	// at column d.
	s.diff = grow(s.diff, len(key)+1)
	clear(s.diff)
	for r := 1; r < rows; r++ {
		d := 0
		for d < len(key) && s.same(d, rows, r) {
			d++
		}
		s.diff[d]++
	}
	runs := 1
	for d := range key {
		runs += s.diff[d]
		w.keyStats = binary.AppendUvarint(w.keyStats, uint64(runs))
	}
}

// Close writes the TLV footer and fixed 64-byte trailer; the part is complete
// once it returns nil.
func (w *Writer) Close() error {
	if w.writerBuffers == nil {
		return w.err
	}
	defer w.dropPlans()
	defer func() { w.groupMem.release(w.groupMem.bytes) }()
	defer w.blobStage.close()

	w.closeGroup(true)

	var blobMeta blobTierMeta
	if w.hasBlobTier {
		blobMeta.BlobColumns = w.blobStage.cols
		if w.passthroughSidecarUsed && w.opts.PassthroughSidecar != nil {
			sc := *w.opts.PassthroughSidecar
			blobMeta.Sidecar = &sc
		}
		if w.blobStage.total > 0 {
			if blobMeta.Sidecar == nil && w.opts.BlobSidecar != nil && w.opts.BlobSidecarBytes > 0 && w.blobStage.total >= uint64(w.opts.BlobSidecarBytes) {
				r, serr := w.blobStage.reader()
				if serr != nil && w.err == nil {
					w.err = serr
				} else if serr == nil {
					ref, werr := w.opts.BlobSidecar.WriteBlobSidecar(r, w.blobStage.total, w.blobStage.sha256Prefix())
					if werr != nil && w.err == nil {
						w.err = werr
					} else if werr == nil {
						blobMeta.Sidecar = &ref
					}
				}
			} else {
				blobMeta.ColdOff = w.off
				blobMeta.ColdLen = w.blobStage.total
				if cerr := w.blobStage.copyTo(w.write); cerr != nil && w.err == nil {
					w.err = cerr
				}
			}
		}
		w.blobStage.close()
	}

	zsection := w.writeZstdDicts()
	var dicts []byte
	var hasDicts, hasCompactExc bool
	if w.opts.Dictionary {
		dicts, hasDicts, hasCompactExc = w.writeDictionaries()
	}

	timeSlicesSec, hasTimeSlices := w.writeTimeSlices()

	dirsOff := w.off
	dirsLen := uint64(len(w.dirs))
	var dirsCRC uint32
	if len(w.dirs) > 0 {
		dirsCRC = crc32.Checksum(w.dirs, castagnoli)
		w.write(w.dirs)
	}

	var fb tlvFooterBuilder

	// SEC_PATHS (required)
	pathsBuf := binary.AppendUvarint(nil, uint64(len(w.paths)))
	for _, p := range w.paths {
		pathsBuf = binary.AppendUvarint(pathsBuf, uint64(len(p)))
		pathsBuf = append(pathsBuf, p...)
	}
	pathsBuf = w.appendNoWords(pathsBuf)
	fb.addCompressible(secPaths, secRequired, pathsBuf, footerPathsZstdMin, w.opts.Level)

	// SEC_SORT_KEY (optional, present iff ordered)
	if w.opts.Ordered {
		sortBuf := binary.AppendUvarint(nil, uint64(len(w.opts.SortKey)))
		for _, path := range w.opts.SortKey {
			sortBuf = binary.AppendUvarint(sortBuf, uint64(w.ids[path]))
		}
		sortBuf = append(sortBuf, w.keys...)
		sortBuf = binary.AppendUvarint(sortBuf, uint64(len(w.lastKey)))
		sortBuf = append(sortBuf, w.lastKey...)
		sortBuf = append(sortBuf, w.keyStats...)
		fb.addCompressible(secSortKey, 0, sortBuf, footerSortKeyZstdMin, w.opts.Level)
	}

	// SEC_BLOCK_INDEX (required, always raw for O(1) direct mmap access)
	fb.addRaw(secBlockIndex, secRequired, w.index)

	// SEC_FILTERS (optional, present iff part has token filters)
	if len(w.closedGroups) > 0 {
		entrySize := groupEntrySize
		if w.hasGroupWordIndex {
			entrySize = groupEntryWordIndexSize
		}
		filtBuf := make([]byte, 0, 2*binary.MaxVarintLen64+len(w.filters)+len(w.closedGroups)*entrySize+len(w.closedGroupCols)*24)
		filtBuf = binary.AppendUvarint(filtBuf, uint64(len(w.filters)/filterEntrySize))
		filtBuf = binary.AppendUvarint(filtBuf, uint64(len(w.closedGroups)))
		filtBuf = append(filtBuf, w.filters...)
		for i := range w.closedGroups {
			cg := &w.closedGroups[i]
			filtBuf = binary.LittleEndian.AppendUint64(filtBuf, cg.off)
			filtBuf = binary.LittleEndian.AppendUint64(filtBuf, cg.size)
			filtBuf = binary.LittleEndian.AppendUint32(filtBuf, cg.stripes)
			if w.hasGroupWordIndex {
				filtBuf = binary.LittleEndian.AppendUint64(filtBuf, cg.wordDirsOff)
				filtBuf = binary.LittleEndian.AppendUint64(filtBuf, cg.wordDirsLen)
				filtBuf = binary.LittleEndian.AppendUint64(filtBuf, cg.wordListsOff)
				filtBuf = binary.LittleEndian.AppendUint64(filtBuf, cg.wordListsLen)
			}
		}
		if w.hasGroupWordIndex {
			for i := range w.closedGroups {
				cg := &w.closedGroups[i]
				cols := w.closedGroupCols[cg.colsFrom:cg.colsTo]
				filtBuf = binary.AppendUvarint(filtBuf, uint64(len(cols)))
				for j := range cols {
					col := &cols[j]
					filtBuf = binary.AppendUvarint(filtBuf, uint64(col.pathID))
					filtBuf = append(filtBuf, byte(col.kind))
					filtBuf = binary.AppendUvarint(filtBuf, col.dirsOff)
					filtBuf = binary.AppendUvarint(filtBuf, col.dirsLen)
					filtBuf = binary.AppendUvarint(filtBuf, col.listsOff)
					filtBuf = binary.AppendUvarint(filtBuf, col.listsLen)
				}
			}
		}
		fb.addCompressible(secFilters, 0, filtBuf, footerFiltersZstdMin, w.opts.Level)
	}

	// SEC_TOTALS (required, always raw)
	var totalsBuf [6 * binary.MaxVarintLen64]byte
	totals := totalsBuf[:0]
	totals = binary.AppendUvarint(totals, w.rows)
	totals = binary.AppendUvarint(totals, w.raw)
	totals = binary.AppendUvarint(totals, zigzag(w.minT))
	totals = binary.AppendUvarint(totals, zigzag(w.maxT))
	totals = binary.AppendUvarint(totals, dirsOff)
	totals = binary.AppendUvarint(totals, dirsLen)
	fb.addRaw(secTotals, secRequired, totals)

	if len(w.bm25) > 0 {
		fb.addCompressible(secBM25Stats, 0, w.bm25Footer(), footerCountsZstdMin, w.opts.Level)
	}

	// SEC_PART_WORD_COUNTS (optional; Zstd-compressed and lazily decoded on read)
	if pwc := w.partWordCountsFooter(); len(pwc) > 0 {
		maxStored := w.pwcMaxBytes
		if maxStored <= 0 {
			maxStored = int(max(uint64(pwcMaxFloorBytes), w.off/1024))
		}
		fb.addCompressibleCapped(secPartWordCounts, 0, pwc, footerWordCountsZstdMin, w.opts.Level, maxStored)
	}

	// SEC_PART_INT_SUMS (optional; Zstd-compressed and lazily decoded on read)
	if pis := w.partIntSumsFooter(); len(pis) > 0 {
		fb.addCompressible(secPartIntSums, 0, pis, footerIntSumsZstdMin, w.opts.Level)
	}

	// SEC_COUNTS (optional, present iff at least one path is counted)
	if !w.noCounts {
		if sums := w.appendSums(nil); len(sums) > 1 {
			fb.addCompressible(secCounts, 0, sums, footerCountsZstdMin, w.opts.Level)
		}
	}

	// SEC_TIME_COUNTS (optional, Zstd-compressed and lazily decoded on read)
	if len(w.timeCounts) > 0 {
		fb.addCompressible(secTimeCounts, 0, w.timeCounts, footerTimeCountsZstdMin, w.opts.Level)
	}

	// SEC_TIME_SLICES (optional, Zstd-compressed and lazily decoded on read)
	if hasTimeSlices {
		fb.addCompressible(secTimeSlices, 0, timeSlicesSec, footerTimeSlicesZstdMin, w.opts.Level)
	}

	// SEC_BLOB_TIER (required when IncompatBlobTier is set)
	if w.hasBlobTier {
		fb.addRaw(secBlobTier, secRequired, encodeBlobTierSection(blobMeta))
	}

	if len(zsection) > 0 {
		var flags uint16
		if len(w.zdicts.used) > 0 {
			flags = secRequired
		}
		fb.addRaw(secZstdDicts, flags, zsection)
	}
	// SEC_DICTIONARIES (required iff IncompatPartDict; optional if only tried is present)
	if len(dicts) > 0 {
		flags := uint16(0)
		if hasDicts {
			flags = secRequired
		}
		fb.addRaw(secDictionaries, flags, dicts)
	}

	// SEC_NUM_RANGES (optional, present when token filters are enabled and blocks exist)
	if len(w.closedGroups) > 0 && len(w.numRanges) > 0 {
		fb.addCompressible(secNumRanges, 0, w.numRanges, footerNumRangesZstdMin, w.opts.Level)
	}

	// SEC_COLUMN_KINDS (optional, raw 1 byte per path for cold CachedKinds)
	fb.addRaw(secColumnKinds, 0, w.colKinds)
	if folds := w.appendTimeFolds(w.stats[:0]); len(folds) > 0 {
		fb.addRaw(secTimeFolds, 0, folds)
	}

	// SEC_SHARED_WORDS (required when IncompatSharedWordIndex is set)
	if w.hasSharedWordIndex {
		swBuf := make([]byte, 0, len(w.sharedWords)*12)
		for i := range w.sharedWords {
			sw := &w.sharedWords[i]
			swBuf = binary.AppendUvarint(swBuf, uint64(sw.dirLen))
			if sw.dirLen > 0 {
				swBuf = binary.AppendUvarint(swBuf, uint64(sw.dirOff))
				swBuf = binary.AppendUvarint(swBuf, uint64(sw.listsOff))
				swBuf = binary.AppendUvarint(swBuf, uint64(sw.listsLen))
			}
		}
		fb.addCompressible(secSharedWords, secRequired, swBuf, footerSharedWordsZstdMin, w.opts.Level)
	}

	hotTailFallback := w.off
	hasRecent := false
	if w.recent != nil && w.err == nil {
		payload, places, fallback, err := w.recent.encode(w)
		if err != nil {
			w.err = err
		} else if fallback {
			w.needsRecentFallback = true
		} else if len(payload) > 0 {
			recentOff := w.off
			recentSec := encodeRecentSection(recentOff, uint64(len(payload)), places)
			basePartBytes := w.off + uint64(fb.encodedLen()) + trailerSize
			added := uint64(len(payload) + sectionDescSize + len(recentSec))
			if recentFits(w.rows, basePartBytes, added) {
				w.write(payload)
				fb.addRaw(secRecent, 0, recentSec)
				hasRecent = true
				hotTailFallback = recentOff
			}
		}
	}

	footer := fb.finish(nil)
	footerOff := w.off
	footerLen := uint64(len(footer))
	w.write(footer)
	if !hasRecent {
		hotTailFallback = footerOff
	}

	var compatFlags, incompatFlags uint64
	compatFlags |= CompatColumnKinds | CompatIndexDirLen
	if hasRecent {
		compatFlags |= CompatRecentBlock
	}
	if len(w.closedGroups) > 0 && !w.opts.NoNgramFilter {
		compatFlags |= CompatNgramFilters
	}
	if hasDicts {
		incompatFlags |= IncompatPartDict
		compatFlags |= CompatDictMetaTail
	}
	if hasCompactExc {
		incompatFlags |= IncompatCompactDictExceptions
	}
	if w.hasSharedResidual {
		incompatFlags |= IncompatSharedResidual
	}
	if fb.anyZstd {
		incompatFlags |= IncompatZstdFooter
	}
	if w.hasGroupWordIndex {
		incompatFlags |= IncompatGroupWordIndex
	}
	if w.hasSharedWordIndex {
		incompatFlags |= IncompatSharedWordIndex
	}
	if w.hasWordSummaryExt {
		incompatFlags |= IncompatWordSummaryExt
	}
	if w.hasWordSummaryV2 {
		incompatFlags |= IncompatWordSummaryV2
	}
	if w.hasWordGroupCounts {
		incompatFlags |= IncompatWordGroupCounts
	}
	if w.hasPageFilter {
		incompatFlags |= IncompatPageFilter
	}
	if w.hasStringBounds {
		compatFlags |= CompatStringBounds
	}
	if w.hasSingleToken {
		compatFlags |= CompatSingleToken
	}
	if w.hasWordRows {
		compatFlags |= CompatWordRows
	}
	if w.opts.DeferredIndexes {
		compatFlags |= CompatDeferredIndexes
	}
	if w.opts.NoWordIndex {
		compatFlags |= CompatNoWordIndex
	}
	if hasTimeSlices {
		compatFlags |= CompatTimeSlices
	}
	if w.hasPackedExceptions {
		incompatFlags |= IncompatPackedExceptions
	}
	if w.hasBlobTier {
		incompatFlags |= IncompatBlobTier
		if w.zdicts != nil && len(w.zdicts.used) > 0 {
			incompatFlags |= IncompatZstdDicts
		}
	}

	eof := footerOff + footerLen + trailerSize
	var trailer [trailerSize]byte
	encodeTrailerV1(trailer[:], trailerV1{
		footerOff:       footerOff,
		footerLen:       footerLen,
		hotTailOff:      computeHotTailOff(dirsOff, hotTailFallback, eof),
		compatFlags:     compatFlags,
		incompatFlags:   incompatFlags,
		footerCRC:       crc32.Checksum(footer, castagnoli),
		tokenUnicodeVer: currentTokenUnicodeVer,
		dirsCRC:         dirsCRC,
	})
	w.write(trailer[:])
	writerPool.Put(w.writerBuffers)
	w.writerBuffers, w.verifiedGroup, w.w, w.opts = nil, nil, nil, Options{}
	err := w.err
	if err == nil {
		w.err = errClosed
	}

	return err
}

// appendNoWords appends the paths without words: their number, then the id
// of each.
func (w *Writer) appendNoWords(dst []byte) []byte {
	n := 0
	for _, no := range w.noWords {
		if no {
			n++
		}
	}
	dst = binary.AppendUvarint(dst, uint64(n))
	for id, no := range w.noWords {
		if no {
			dst = binary.AppendUvarint(dst, uint64(id))
		}
	}

	return dst
}

// appendSums appends the counted paths: their number, then for each its
// id, the number of its values, and the values in order with their rows.
func (w *Writer) appendSums(dst []byte) []byte {
	n := 0
	for i := range w.sums {
		if w.sums[i].counts() {
			n++
		}
	}
	dst = binary.AppendUvarint(dst, uint64(n))
	var values []string
	for id := range w.sums {
		s := &w.sums[id]
		if !s.counts() {
			continue
		}
		values = values[:0]
		for v := range s.index {
			values = append(values, v)
		}
		slices.Sort(values)
		dst = binary.AppendUvarint(dst, uint64(id))
		dst = binary.AppendUvarint(dst, uint64(len(values)))
		for _, v := range values {
			dst = binary.AppendUvarint(dst, uint64(len(v)))
			dst = append(dst, v...)
			dst = binary.AppendUvarint(dst, s.rows[s.index[v]])
		}
	}

	return dst
}

// dictBuilder finds the distinct values of a byte column.
type dictBuilder struct {
	slots []uint32 // entry number + 1, 0 when empty
	hash  []uint64
	first []uint32 // value number of each entry's first occurrence
	codes []uint32 // entry number of every value
	order []uint32 // entry numbers sorted by value
	rank  []uint32 // position of each entry in order
	keys  []dictKey
	seen  []uint64 // hashes of the values fewRepeats has met
}

// maxRepeats is the share of values, one in this many, that may repeat an
// earlier one before a column counts as having repeats worth finding.
const maxRepeats = 32

// fewRepeats reports whether nearly every value of c that is not empty
// differs from all values before it: a packed section leaves the empty ones
// out, so they repeat nothing it holds. When none of the first eighth of the
// values repeats, it takes the rest to repeat as little: a column at the
// limit would show repeats there but for a chance of about e^-(limit/64).
func (d *dictBuilder) fewRepeats(c *shred.Column) bool {
	size := 64
	for size < 2*c.Count {
		size *= 2
	}
	if cap(d.seen) < size {
		d.seen = make([]uint64, size)
	}
	seen := d.seen[:size]
	clear(seen)
	mask := uint64(size - 1)
	repeats, limit := 0, c.Count/maxRepeats
	sample := max(c.Count/8, 1)
	for i := 0; i < c.Count; i++ {
		if i == sample && repeats == 0 && limit >= 64 {
			return true
		}
		v := c.Bytes(i)
		if len(v) == 0 {
			continue
		}
		// Zero marks an empty slot.
		h := xxhash.Sum64(v) | 1
		slot := h & mask
		for seen[slot] != 0 && seen[slot] != h {
			slot = (slot + 1) & mask
		}
		if seen[slot] == h {
			if repeats++; repeats > limit {
				return false
			}

			continue
		}
		seen[slot] = h
	}

	return true
}

// dictKey is an entry of a dictionary with the bytes of its value that
// most often tell it from the others: the eight after the bytes that all
// the values begin with, as a number that orders as they do.
type dictKey struct {
	head  uint64
	entry uint32
}

// sortEntries puts the entries in order by their values.
func (d *dictBuilder) sortEntries(c *shred.Column) {
	value := func(entry uint32) []byte { return c.Bytes(int(d.first[entry])) }
	shared := value(0)
	for entry := 1; entry < len(d.first) && len(shared) > 0; entry++ {
		v := value(uint32(entry))
		n := 0
		for n < len(shared) && n < len(v) && v[n] == shared[n] {
			n++
		}
		shared = shared[:n]
	}
	d.keys = d.keys[:0]
	for entry := range d.first {
		v := value(uint32(entry))[len(shared):]
		var head [8]byte
		copy(head[:], v)
		d.keys = append(d.keys, dictKey{binary.BigEndian.Uint64(head[:]), uint32(entry)})
	}
	slices.SortFunc(d.keys, func(a, b dictKey) int {
		if a.head != b.head {
			return cmp.Compare(a.head, b.head)
		}

		return bytes.Compare(value(a.entry), value(b.entry))
	})
	for i, k := range d.keys {
		d.order[i] = k.entry
	}
}

// build reports the number of distinct values of c and whether a dictionary
// pays off: every value equal, or at most half as many entries as values,
// or seven in eight when wide is set, for entries that pack. A column whose
// values repeat too seldom for the wider one is not given to it.
func (d *dictBuilder) build(c *shred.Column, wide bool) (distinct int, ok bool) {
	n := c.Count
	limit := min(n/2, maxDictSize)
	if wide {
		limit = min(n-n/8, maxDictSize)
	}
	if n < 8 {
		limit = 1
	}
	if !wide && n >= 1024 && d.sampleAllDistinct(c) {
		return 0, false
	}
	size := 64
	for size < 2*(limit+1) {
		size *= 2
	}
	if cap(d.slots) < size {
		d.slots = make([]uint32, size)
	}
	d.slots = d.slots[:size]
	clear(d.slots)
	d.hash, d.first, d.codes = d.hash[:0], d.first[:0], d.codes[:0]
	if c.Ends64 == nil {
		ok = buildCodes(d, c.Data, c.Ends[:n], limit)
	} else {
		ok = buildCodes(d, c.Data, c.Ends64[:n], limit)
	}
	if !ok {
		return 0, false
	}
	distinct = len(d.first)
	d.order = d.order[:0]
	for i := 0; i < distinct; i++ {
		d.order = append(d.order, uint32(i))
	}
	d.sortEntries(c)
	if cap(d.rank) < distinct {
		d.rank = make([]uint32, distinct)
	}
	d.rank = d.rank[:distinct]
	for pos, entry := range d.order {
		d.rank[entry] = uint32(pos)
	}

	return distinct, true
}

// buildCodes walks the packed values in order, even for sparse columns.
// Only the first value of an equal run needs a hash and a table lookup.
func buildCodes[T uint32 | uint64](d *dictBuilder, data []byte, ends []T, limit int) bool {
	slots := d.slots
	mask := uint64(len(slots) - 1)
	var prevVal []byte
	var prevCode uint32
	var lo T
	for i, end := range ends {
		val := data[lo:end]
		lo = end
		if i > 0 && sameDictValue(val, prevVal) {
			d.codes = append(d.codes, prevCode)
			continue
		}
		prevVal = val
		// The hash only selects a slot. Codes follow first occurrence.
		h := vec.Hash(val)
		slot := h & mask
		for {
			e := slots[slot]
			if e == 0 {
				if len(d.first) == limit {
					return false
				}
				slots[slot] = uint32(len(d.first)) + 1
				prevCode = uint32(len(d.first))
				d.hash = append(d.hash, h)
				d.first = append(d.first, uint32(i))

				break
			}
			if d.hash[e-1] == h {
				first := d.first[e-1]
				var start T
				if first > 0 {
					start = ends[first-1]
				}
				if bytes.Equal(data[start:ends[first]], val) {
					prevCode = e - 1
					break
				}
			}
			slot = (slot + 1) & mask
		}
		d.codes = append(d.codes, prevCode)
	}

	return true
}

// Values such as numbered service names often share a long prefix.
// Check the last byte before comparing the whole value.
func sameDictValue(a, b []byte) bool {
	n := len(a)
	if n != len(b) {
		return false
	}

	return n == 0 || a[n-1] == b[n-1] && bytes.Equal(a, b)
}

// sampleAllDistinct reports whether 64 evenly spaced values are all
// different, which rules a dictionary out without hashing the column.
func (d *dictBuilder) sampleAllDistinct(c *shred.Column) bool {
	var seen [64]uint64
	step := c.Count / len(seen)
	for i := range seen {
		h := xxhash.Sum64(c.Bytes(i * step))
		for _, prev := range seen[:i] {
			if prev == h {
				return false
			}
		}
		seen[i] = h
	}

	return true
}

func (w *Writer) noWordPaths() []string {
	var paths []string
	for id, no := range w.noWords {
		if no {
			paths = append(paths, w.paths[id])
		}
	}

	return paths
}

func (w *Writer) releaseRecent() {
	if w.recent != nil {
		recentTrackerPool.Put(w.recent)
		w.recent = nil
	}
}

// NeedsRecentFallback reports whether online recent-row tracking hit its
// in-memory byte cap before later rows evicted the oversized entries, so
// the caller should append SEC_RECENT via Part.RecentSuffix after Close.
func (w *Writer) NeedsRecentFallback() bool { return w.needsRecentFallback }

// Counts returns the rows and blocks of the part so far, the blocks of them
// taken over as their source stored them, and those whose lists of words
// the writer built.
func (w *Writer) Counts() (rows uint64, blocks, copied, indexed int) {
	return w.rows, len(w.index) / indexEntrySize, w.copied, w.listed
}
