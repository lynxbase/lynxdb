package part

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Part is an opened, immutable part that reads only the bytes it was opened
// on, which must stay valid and unchanged while it is in use.
type Part struct {
	bm25       []bm25Loc
	bm25Totals map[uint32]BM25Stats
	soundBM25  []atomic.Uint32

	recent *recentFields
	data   []byte
	// blocks holds the bytes of data; the column chunks are read from it.
	blocks []byte
	paths  []string
	ids    map[string]uint32
	// noWords marks by path id the paths whose strings the token filters
	// leave out.
	noWords []bool
	index   []byte
	// dirs holds the column directories of all blocks, side by side, so
	// that opening blocks reads one region of the part and not one place
	// per block.
	dirs    []byte
	dirsOff int
	dirsLen int
	// detached is set once the index is held apart from data. The
	// directory of a block then moves into 64 KiB slabs on demand when
	// the block is first opened: dirHeld has a bit per block that did,
	// and dirMu guards appending into the current slab.
	detached bool
	hasRest  bool
	restID   uint32
	// counts holds, by path id, the rows of the values of counted paths.
	counts map[uint32]*Counts
	// dicts holds, by path id, the dictionary of every string column that
	// blocks store as codes, and is nil when the part has none.
	dicts []*Dictionary
	// tried holds, by path id, the values of the columns that a merge found
	// not worth a dictionary when it wrote the part.
	tried map[uint32]uint64
	// sound has a bit for every column of every block, at the place of its
	// directory entry, that is set once the bytes of the column were seen
	// to match their checksum, until Recheck clears it; advised has one
	// that is set once the kernel was asked for the bytes ahead of a read,
	// until the pages of the part are let go of. soundHead and advisedHead
	// are the same for the dictionary of a dictionary column, which is read
	// without its codes.
	sound, soundHead     []atomic.Uint64
	advised, advisedHead []atomic.Uint64
	// advisedIndex, advisedIndexDir, advisedCodes, advisedFront and
	// advisedPresence mark the columns whose full index (or sampled word-rows
	// suffix on an unindexed flagWordRows column), whose index directory
	// alone, whose codes of a dictionary, whose front and whose presence were
	// asked for apart from their text.
	advisedIndex, advisedIndexDir, advisedCodes, advisedFront, advisedPresence []atomic.Uint64
	// soundFront, soundCodes and soundPresence mark the fronts of paged
	// chunks, the codes of dictionaries and the presence sections of sparse
	// columns checked on their own, and soundIndex and soundLists the
	// directories (or sampled word-rows suffix) and lists of the indexes of
	// words.
	soundFront, soundCodes, soundPresence []atomic.Uint64
	soundIndex, soundLists                []atomic.Uint64
	// soundPages holds, per column, the pages of its text that TextOf
	// checked on their own; soundListSecs holds, per column, the verified
	// mini-sections (and optional group-codes section) of its word index.
	soundPages      []atomic.Uint64
	soundListSecs   []atomic.Uint32
	advisedPages    []atomic.Uint64
	advisedListSecs []atomic.Uint32
	dirMu           sync.Mutex
	dirSlabs        atomic.Pointer[dirSlabTable]
	dirCur          *dirSlab
	dirCurIdx       uint32
	dirCurOff       int
	dirSlabCount    uint32
	folds           []timeFold
	footerKinds     []uint8 // union of column kinds per path from SEC_COLUMN_KINDS
	kindsOnce       sync.Once
	dirKinds        []uint8 // fallback union of column kinds from cached directories
	dirHeld         []atomic.Uint64
	dirOpens        atomic.Int32
	dirAdvised      []atomic.Uint64
	// filters holds an entry for every token filter, block after block,
	// and groups locates them; every block names its group and its first
	// filter, and a part without filters has neither.
	filters []byte
	groups  []filterGroup
	// sharedWords holds, per block, the co-located small-column WordIndex
	// locator when IncompatSharedWordIndex is set; sharedWordSlotBase is
	// the first slot in soundIndex/soundLists/soundListSecs reserved for
	// block-level shared word indexes.
	sharedWords        []sharedWordLoc
	sharedWordSlotBase uint32
	// readAhead, when set, is told which bytes of block data are about to
	// be read; dirReadAhead, when set, is told which bytes of block
	// directories are about to be read on the directory mapping.
	readAhead    func(off, n int)
	dirReadAhead func(off, n int)
	// objects maps each object path to the path ids of the columns that hold
	// its members, once objectsOnce has listed them.
	objectsOnce sync.Once
	objects     map[string][]uint32
	// misses holds, by condition, the blocks found to hold no row passing
	// it; missClock orders the uses of the conditions.
	missMu    sync.RWMutex
	misses    map[string]*Misses
	missClock atomic.Uint64

	// Trailer metadata recorded at EOF.
	source          PartSource
	policy          IOPolicy
	size            int64
	totalSize       uint64
	footerOff       uint64
	footerLen       uint64
	hotTailOff      uint64
	compatFlags     uint64
	incompatFlags   uint64
	tokenUnicodeVer uint16
	dirsCRC         uint32
	memBudget       *mem.Budget

	// hasNgrams is set when blocks carry per-block n-gram filters.
	hasNgrams  bool
	numRangeAt []uint32
	numRanges  [][2]uint64
	ordered    bool
	sortKey    []string
	// firstKeys holds the encoded sort key of each block's first row.
	firstKeys [][]byte
	// lastKey holds the encoded sort key of the last row.
	lastKey []byte
	// keyStats holds, per block, the leading key columns its first row
	// shares with the row before it, then the number of distinct key
	// prefixes of every length.
	keyStats []uint32
	// SEC_TIME_COUNTS stays compressed until the first TimeCounts,
	// NarrowTimeCounts, NoneWithin, or copyTimeCounts call.
	timeCountsOnce   sync.Once
	timeCountsRaw    []byte
	timeCountsRawLen uint32
	timeCountsZstd   bool
	timeCounts       []byte
	timeCountAt      []uint32
	timeCountsErr    error
	// SEC_TIME_SLICES stays compressed until the first time-window lookup.
	timeSlicesOnce   sync.Once
	timeSlicesRaw    []byte
	timeSlicesRawLen uint32
	timeSlicesZstd   bool
	timeSlices       atomic.Pointer[timeSlicesDir]
	timeSlicesErr    error
	// SEC_PART_WORD_COUNTS stays compressed until the first part-wide word count lookup.
	wordCountsOnce   sync.Once
	wordCountsRaw    []byte
	wordCountsRawLen uint32
	wordCountsZstd   bool
	wordCounts       map[uint32]*PartWordCounts
	wordCountsErr    error
	// SEC_PART_INT_SUMS stays compressed until the first part/block integer sum lookup.
	intSumsOnce   sync.Once
	intSumsRaw    []byte
	intSumsRawLen uint32
	intSumsZstd   bool
	intSums       map[uint32]*PartIntSums
	intSumsErr    error

	// Cold blob tier metadata (SEC_BLOB_TIER) and lazy sidecar/verification state.
	// Remains nil on non-blob parts (0 bytes allocated).
	blob   *partBlobState
	zdicts *zdictState

	// cacheID uniquely identifies this immutable part within the process for
	// result reuse; assigned monotonically on open.
	cacheID uint64
	// Rows is the number of rows in the part.
	Rows uint64
	// RawBytes is the size of the ingested input the part was built from.
	RawBytes uint64
	// MinTime and MaxTime bound the row timestamps.
	MinTime int64
	MaxTime int64
}

// sharedWordLoc locates one block's co-located small-column WordIndex inside
// its filter group's GroupWordDirs and GroupWordLists runs.
type sharedWordLoc struct {
	dirOff   uint32
	dirLen   uint32
	listsOff uint32
	listsLen uint32
}

// groupWordCol locates one indexed (pathID, kind) column's contiguous runs
// inside a filter group's GroupWordDirs and GroupWordLists regions.
type groupWordCol struct {
	pathID   uint32
	kind     vec.Kind
	dirsOff  uint64
	dirsLen  uint64
	listsOff uint64
	listsLen uint64
}

// filterGroup locates the token filters of a run of blocks: size bytes at
// off, which hold stripes stripes of stripe filter blocks each, optionally
// followed by contiguous GroupWordDirs and GroupWordLists runs.
type filterGroup struct {
	off          uint64
	size         uint64
	stripes      uint64
	stripe       uint64
	wordDirsOff  uint64
	wordDirsLen  uint64
	wordListsOff uint64
	wordListsLen uint64
	wordCols     []groupWordCol
	// first is the group's first block and blocks their number.
	first, blocks int32
	// spans holds, for the columns last looked up, where the pieces of
	// their filters lie in a stripe of the group; turn counts the entries
	// replaced.
	spans [8]filterSpan
	turn  atomic.Uint32
	// sound has a bit for every page of the group whose checksum was seen
	// to match, and advised one for every page that the kernel was asked
	// for ahead of lookups, since the pages were last let go of.
	sound            []atomic.Uint64
	advised          []atomic.Uint64
	wordDirsAdvised  []atomic.Uint64
	wordListsAdvised []atomic.Uint64
}

func (g *filterGroup) findWordCol(pathID uint32, kind vec.Kind) (int, *groupWordCol) {
	lo, hi := 0, len(g.wordCols)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := &g.wordCols[mid]
		if c.pathID < pathID || (c.pathID == pathID && c.kind < kind) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(g.wordCols) && g.wordCols[lo].pathID == pathID && g.wordCols[lo].kind == kind {
		return lo, &g.wordCols[lo]
	}

	return -1, nil
}

// nextPartCacheID allocates process-unique identifiers for opened parts.
var nextPartCacheID atomic.Uint64

// CacheID returns the process-unique identifier for this immutable part.
func (p *Part) CacheID() uint64 { return p.cacheID }

// SetCacheID overrides the part's process-unique cache identifier so an
// immutable local part remapped after pool eviction preserves result-cache identity.
func (p *Part) SetCacheID(id uint64) {
	if p != nil && id != 0 {
		p.cacheID = id
	}
}

func (p *Part) hasGroupWordIndex() bool {
	return p.incompatFlags&IncompatGroupWordIndex != 0
}

// HasWordIndex reports whether the part carries co-located word lists.
func (p *Part) HasWordIndex() bool {
	return p.hasGroupWordIndex()
}

// DeferredIndexes reports whether this part was written as a shallow tier
// with deferred indexes and still requires a final rewrite.
func (p *Part) DeferredIndexes() bool {
	return p.compatFlags&CompatDeferredIndexes != 0
}

// NoWordIndex reports whether the part was written with word lists disabled.
func (p *Part) NoWordIndex() bool {
	return p.compatFlags&(CompatNoWordIndex|CompatWordRows) != 0
}

// HasStringColumns reports whether the part contains any string or variant
// columns according to SEC_COLUMN_KINDS (or true when SEC_COLUMN_KINDS is absent).
func (p *Part) HasStringColumns() bool {
	if len(p.footerKinds) == 0 {
		return p.Rows > 0
	}
	const strMask = (1 << vec.KindString) | (1 << vec.KindVariant)
	for _, k := range p.footerKinds {
		if k&strMask != 0 {
			return true
		}
	}

	return false
}

// HasSharedWords reports whether block i carries a shared small-column WordIndex.
func (p *Part) HasSharedWords(i int) bool {
	return i >= 0 && i < len(p.sharedWords) && p.sharedWords[i].dirLen > 0
}

// filterSpan is the range of filter blocks, from and to in the halves of
// span, that the filters of the column named by key take in a stripe.
type filterSpan struct{ key, span atomic.Uint64 }

// span returns where the filters of the column named by key lie in a
// stripe of the group, when the group remembers it.
func (g *filterGroup) span(key uint64) (from, to uint64, ok bool) {
	for i := range g.spans {
		if g.spans[i].key.Load() == key+1 {
			v := g.spans[i].span.Load()

			return v >> 32, v & math.MaxUint32, true
		}
	}

	return 0, 0, false
}

func (g *filterGroup) keepSpan(key, from, to uint64) {
	e := &g.spans[g.turn.Add(1)%uint32(len(g.spans))]
	e.key.Store(0)
	e.span.Store(from<<32 | to)
	e.key.Store(key + 1)
}

// advisePages asks for pages [first, end) of the group through readAhead,
// unless all of them were asked for since the pages were last let go of, and
// reports whether it asked.
func (g *filterGroup) advisePages(first, end uint64, readAhead func(off, n int)) bool {
	for page := first; page < end; page++ {
		if g.advised[page>>6].Load()>>(page&63)&1 == 0 {
			from := first * filterPage
			to := min(end*filterPage, g.size)
			readAhead(int(g.off+from), int(to-from))
			for p := first; p < end; p++ {
				g.advised[p>>6].Or(1 << (p & 63))
			}

			return true
		}
	}

	return false
}

// advise asks for the pages that hold the bytes from to of the group
// through readAhead, unless all of them were asked for since the pages were
// last let go of, and reports whether it asked.
func (g *filterGroup) advise(from, to uint64, readAhead func(off, n int)) bool {
	return g.advisePages(from/filterPage, (to+filterPage-1)/filterPage, readAhead)
}

// aheadGroups is the number of groups after the one a lookup reads whose
// pages it asks for as well: a scan of the part then finds them read, and
// the device reads several at a time.
const aheadGroups = 8

// maxFilterBlocks bounds the filter blocks of one filter so that scaling a
// hash to them stays within 64 bits.
const maxFilterBlocks = 1 << 32

// Open validates the LXPT v1 trailer and TLV footer of a part held in data
// without touching offset 0.
func Open(data []byte) (*Part, error) {
	return openAt(data, 0, uint64(len(data)), nil)
}

// OpenWithBudget validates the LXPT v1 trailer and TLV footer of data,
// charging any Zstd footer decompression buffers against budget.
func OpenWithBudget(data []byte, budget *mem.Budget) (*Part, error) {
	return openAt(data, 0, uint64(len(data)), budget)
}

// OpenTail opens a cold part from its trailing bytes [totalSize-len(tail), totalSize)
// without reading offset 0 or issuing a HEAD request. When tail also covers
// dirs (e.g. fetched from TailHint.HotTailOff), block directories are attached
// immediately with zero extra reads. If tail does not cover the full TLV
// footer, OpenTail returns ErrTailTooShort.
func OpenTail(tail []byte, totalSize int64) (*Part, error) {
	return OpenTailWithBudget(tail, totalSize, nil)
}

// OpenTailWithBudget is like OpenTail and charges Zstd footer decompression
// buffers against budget.
func OpenTailWithBudget(tail []byte, totalSize int64, budget *mem.Budget) (*Part, error) {
	if totalSize < headerSize+trailerSize || len(tail) < trailerSize || uint64(len(tail)) > uint64(totalSize) {
		return nil, ErrCorrupt
	}
	baseOff := uint64(totalSize) - uint64(len(tail))

	return openAt(tail, baseOff, uint64(totalSize), budget)
}

func openAt(buf []byte, baseOff, totalSize uint64, budget *mem.Budget) (*Part, error) {
	if totalSize < headerSize+trailerSize || len(buf) < trailerSize || baseOff > totalSize || uint64(len(buf)) != totalSize-baseOff {
		return nil, ErrCorrupt
	}
	tr, err := decodeTrailerV1(buf[len(buf)-trailerSize:], totalSize)
	if err != nil {
		return nil, err
	}
	if tr.footerOff < baseOff {
		return nil, ErrTailTooShort
	}
	footer := buf[tr.footerOff-baseOff : tr.footerOff-baseOff+tr.footerLen]
	if crc32.Checksum(footer, castagnoli) != tr.footerCRC {
		return nil, ErrCorrupt
	}

	var descBuf [24]sectionDesc
	descs, err := parseSectionTable(footer, descBuf[:0])
	if err != nil {
		return nil, err
	}
	var sec [secPartIntSums + 1]sectionDesc
	var has [secPartIntSums + 1]bool
	for _, d := range descs {
		if d.id >= secPaths && d.id <= secPartIntSums {
			sec[d.id] = d
			has[d.id] = true
		}
	}
	if !has[secPaths] || !has[secBlockIndex] || !has[secTotals] {
		return nil, ErrCorrupt
	}
	if (tr.incompatFlags&IncompatBlobTier != 0) != has[secBlobTier] {
		return nil, ErrCorrupt
	}
	if tr.incompatFlags&IncompatPartDict != 0 && !has[secDictionaries] {
		return nil, ErrCorrupt
	}
	if tr.incompatFlags&IncompatSharedResidual != 0 && tr.incompatFlags&IncompatPartDict == 0 {
		return nil, ErrCorrupt
	}
	if tr.incompatFlags&IncompatCompactDictExceptions != 0 && tr.incompatFlags&IncompatPartDict == 0 {
		return nil, ErrCorrupt
	}
	if tr.incompatFlags&IncompatGroupWordIndex != 0 && !has[secFilters] {
		return nil, ErrCorrupt
	}

	var acct mem.Account
	var acctPtr *mem.Account
	if budget != nil {
		acct = mem.NewAccount(budget, "part.open")
		defer acct.ReleaseAll()
		acctPtr = &acct
	}

	p := &Part{
		cacheID:         nextPartCacheID.Add(1),
		size:            int64(totalSize),
		totalSize:       totalSize,
		footerOff:       tr.footerOff,
		footerLen:       tr.footerLen,
		hotTailOff:      tr.hotTailOff,
		compatFlags:     tr.compatFlags,
		incompatFlags:   tr.incompatFlags,
		tokenUnicodeVer: tr.tokenUnicodeVer,
		dirsCRC:         tr.dirsCRC,
		memBudget:       budget,
	}
	if baseOff == 0 {
		p.data = buf
		p.blocks = buf
	}

	// 1. SEC_TOTALS (required).
	totalsPayload, releaseTotals, err := decodeSectionPayload(footer, sec[secTotals], acctPtr, true)
	if err != nil {
		return nil, err
	}
	trdr := reader{buf: totalsPayload}
	p.Rows = trdr.uvarint()
	p.RawBytes = trdr.uvarint()
	p.MinTime = unzigzag(trdr.uvarint())
	p.MaxTime = unzigzag(trdr.uvarint())
	dirsOff, dirsLen := trdr.uvarint(), trdr.uvarint()
	totalsBad := trdr.bad || len(trdr.buf) != 0
	if releaseTotals != nil {
		releaseTotals()
	}
	if totalsBad || dirsOff < headerSize || dirsOff > tr.footerOff || dirsLen > tr.footerOff-dirsOff || tr.hotTailOff < dirsOff {
		return nil, ErrCorrupt
	}
	p.dirsOff, p.dirsLen = int(dirsOff), int(dirsLen)
	if dirsLen > 0 {
		windows := (dirsLen + dirReadAheadBytes - 1) / dirReadAheadBytes
		p.dirAdvised = make([]atomic.Uint64, (windows+63)/64)
	}
	p.sound = make([]atomic.Uint64, p.dirsLen/dirEntrySize/64+1)
	p.soundHead = make([]atomic.Uint64, len(p.sound))
	p.soundFront = make([]atomic.Uint64, len(p.sound))
	p.soundCodes = make([]atomic.Uint64, len(p.sound))
	p.soundPresence = make([]atomic.Uint64, len(p.sound))
	p.soundIndex = make([]atomic.Uint64, len(p.sound))
	p.soundLists = make([]atomic.Uint64, len(p.sound))
	p.soundPages = make([]atomic.Uint64, 64*len(p.sound))
	p.soundListSecs = make([]atomic.Uint32, 64*len(p.sound))
	p.advised = make([]atomic.Uint64, len(p.sound))
	p.advisedHead = make([]atomic.Uint64, len(p.sound))
	p.advisedIndex = make([]atomic.Uint64, len(p.sound))
	p.advisedIndexDir = make([]atomic.Uint64, len(p.sound))
	p.advisedCodes = make([]atomic.Uint64, len(p.sound))
	p.advisedFront = make([]atomic.Uint64, len(p.sound))
	p.advisedPresence = make([]atomic.Uint64, len(p.sound))
	if dirsOff >= baseOff && dirsOff-baseOff+dirsLen <= uint64(len(buf)) {
		p.dirs = buf[dirsOff-baseOff : dirsOff-baseOff+dirsLen]
	}

	// 2. SEC_PATHS (required).
	pathsPayload, releasePaths, err := decodeSectionPayload(footer, sec[secPaths], acctPtr, true)
	if err != nil {
		return nil, err
	}
	pr := reader{buf: pathsPayload}
	nPaths := pr.uvarint()
	if pr.bad || nPaths == 0 || nPaths > uint64(len(pathsPayload)) {
		if releasePaths != nil {
			releasePaths()
		}

		return nil, ErrCorrupt
	}
	p.paths = make([]string, 0, nPaths)
	p.ids = make(map[string]uint32, nPaths)
	for i := uint64(0); i < nPaths; i++ {
		name := string(pr.bytes(pr.uvarint()))
		id := uint32(len(p.paths))
		p.ids[name] = id
		if name == shred.RestPath {
			p.hasRest = true
			p.restID = id
		}
		p.paths = append(p.paths, name)
	}
	p.noWords = make([]bool, len(p.paths))
	for n := pr.uvarint(); n > 0 && !pr.bad; n-- {
		id := pr.uvarint()
		if id >= uint64(len(p.paths)) {
			pr.bad = true

			break
		}
		p.noWords[id] = true
	}
	pathsBad := pr.bad || len(pr.buf) != 0 || p.paths[0] != TimePath
	if releasePaths != nil {
		releasePaths()
	}
	if pathsBad {
		return nil, ErrCorrupt
	}

	// 3. SEC_BLOCK_INDEX (required; always raw on writer for 0-alloc mmap).
	idxPayload, _, err := decodeSectionPayload(footer, sec[secBlockIndex], acctPtr, false)
	if err != nil {
		return nil, err
	}
	if len(idxPayload)%indexEntrySize != 0 {
		return nil, ErrCorrupt
	}
	p.index = idxPayload
	nBlocks := uint64(len(idxPayload) / indexEntrySize)

	hasSharedWI := tr.incompatFlags&IncompatSharedWordIndex != 0
	if hasSharedWI && (!has[secFilters] || tr.incompatFlags&IncompatGroupWordIndex == 0 || !has[secSharedWords]) {
		return nil, ErrCorrupt
	}
	if !hasSharedWI && has[secSharedWords] {
		return nil, ErrCorrupt
	}

	// 4. SEC_FILTERS (optional).
	if has[secFilters] {
		filtPayload, releaseFilt, err := decodeSectionPayload(footer, sec[secFilters], acctPtr, true)
		if err != nil {
			return nil, err
		}
		hasGroupWI := tr.incompatFlags&IncompatGroupWordIndex != 0
		gEntrySize := uint64(groupEntrySize)
		if hasGroupWI {
			gEntrySize = groupEntryWordIndexSize
		}
		fr := reader{buf: filtPayload}
		nFilters, nGroups := fr.uvarint(), fr.uvarint()
		if fr.bad || nFilters == 0 || nGroups == 0 || nFilters > uint64(len(filtPayload))/filterEntrySize || nGroups > nBlocks {
			if releaseFilt != nil {
				releaseFilt()
			}

			return nil, ErrCorrupt
		}
		filtersBytes := fr.bytes(nFilters * filterEntrySize)
		groupsBytes := fr.bytes(nGroups * gEntrySize)
		if fr.bad || (!hasGroupWI && len(fr.buf) != 0) {
			if releaseFilt != nil {
				releaseFilt()
			}

			return nil, ErrCorrupt
		}
		if sec[secFilters].flags&secZstd != 0 {
			p.filters = bytes.Clone(filtersBytes)
		} else {
			p.filters = filtersBytes
		}
		p.groups = make([]filterGroup, nGroups)
		groupsOK := true
		for g, end := 0, uint64(headerSize); g < len(p.groups); g++ {
			e := groupsBytes[uint64(g)*gEntrySize:]
			start, size := binary.LittleEndian.Uint64(e), binary.LittleEndian.Uint64(e[8:])
			stripes := uint64(binary.LittleEndian.Uint32(e[16:]))
			// Every page spends the room of one filter block on its checksum
			// and holds at least one filter block.
			slots, pages := size/tokenfilter.BlockBytes, (size+filterPage-1)/filterPage
			blocks := slots - pages
			if start < end || start > dirsOff || size > dirsOff-start || size%tokenfilter.BlockBytes != 0 ||
				slots <= pages || (blocks+pageBlocks-1)/pageBlocks != pages ||
				stripes == 0 || blocks%stripes != 0 || blocks >= maxFilterBlocks {
				groupsOK = false

				break
			}
			end = start + size
			fg := &p.groups[g]
			fg.off = start
			fg.size = size
			fg.stripes = stripes
			fg.stripe = blocks / stripes
			fg.sound = make([]atomic.Uint64, (pages+63)/64)
			fg.advised = make([]atomic.Uint64, (pages+63)/64)
			if hasGroupWI {
				wDirsOff := binary.LittleEndian.Uint64(e[20:])
				wDirsLen := binary.LittleEndian.Uint64(e[28:])
				wListsOff := binary.LittleEndian.Uint64(e[36:])
				wListsLen := binary.LittleEndian.Uint64(e[44:])
				if wDirsLen == 0 {
					if wDirsOff != 0 || wListsOff != 0 || wListsLen != 0 {
						groupsOK = false

						break
					}
				} else {
					if wDirsOff != end || wDirsLen > dirsOff-wDirsOff ||
						wListsLen == 0 || wListsOff != wDirsOff+wDirsLen || wListsLen > dirsOff-wListsOff {
						groupsOK = false

						break
					}
					end = wListsOff + wListsLen
				}
				fg.wordDirsOff = wDirsOff
				fg.wordDirsLen = wDirsLen
				fg.wordListsOff = wListsOff
				fg.wordListsLen = wListsLen
			}
		}
		if groupsOK && hasGroupWI {
			for g := range p.groups {
				fg := &p.groups[g]
				nCols := fr.uvarint()
				maxCols := uint64(len(p.paths)) * 2
				if hasSharedWI {
					maxCols++
				}
				if fr.bad || (fg.wordDirsLen == 0 && nCols != 0) || (fg.wordDirsLen > 0 && nCols == 0) || nCols > maxCols {
					groupsOK = false

					break
				}
				if nCols == 0 {
					continue
				}
				cols := make([]groupWordCol, 0, nCols)
				var prevDirsEnd, prevListsEnd uint64
				var prevKey uint64
				for ci := uint64(0); ci < nCols; ci++ {
					pid := fr.uvarint()
					kb := fr.bytes(1)
					dOff := fr.uvarint()
					dLen := fr.uvarint()
					lOff := fr.uvarint()
					lLen := fr.uvarint()
					if fr.bad || kb == nil {
						groupsOK = false

						break
					}
					kind := vec.Kind(kb[0])
					isShared := hasSharedWI && pid == uint64(noPath) && kind == 0
					if !isShared && (pid >= uint64(len(p.paths)) || (kind != vec.KindString && kind != vec.KindVariant)) {
						groupsOK = false

						break
					}
					key := pid<<8 | uint64(kind)
					if (ci > 0 && key <= prevKey) ||
						dOff != prevDirsEnd || dLen == 0 || dLen > fg.wordDirsLen-dOff ||
						lOff != prevListsEnd || lLen == 0 || lLen > fg.wordListsLen-lOff {
						groupsOK = false

						break
					}
					prevKey = key
					prevDirsEnd = dOff + dLen
					prevListsEnd = lOff + lLen
					cols = append(cols, groupWordCol{
						pathID:   uint32(pid),
						kind:     kind,
						dirsOff:  dOff,
						dirsLen:  dLen,
						listsOff: lOff,
						listsLen: lLen,
					})
				}
				if !groupsOK || prevDirsEnd != fg.wordDirsLen || prevListsEnd != fg.wordListsLen {
					groupsOK = false

					break
				}
				fg.wordCols = cols
				words := (len(cols) + 63) / 64
				fg.wordDirsAdvised = make([]atomic.Uint64, words)
				fg.wordListsAdvised = make([]atomic.Uint64, words)
			}
			if groupsOK && len(fr.buf) != 0 {
				groupsOK = false
			}
		}
		if releaseFilt != nil {
			releaseFilt()
		}
		if !groupsOK {
			return nil, ErrCorrupt
		}
	}

	// 5. SEC_SORT_KEY (optional).
	if has[secSortKey] {
		p.ordered = true
		sortPayload, _, err := decodeSectionPayload(footer, sec[secSortKey], acctPtr, false)
		if err != nil {
			return nil, err
		}
		sr := reader{buf: sortPayload}
		k := sr.uvarint()
		if sr.bad || k > uint64(len(p.paths)) {
			return nil, ErrCorrupt
		}
		if k > 0 {
			p.sortKey = make([]string, 0, k)
			for range k {
				id := sr.uvarint()
				if sr.bad || id >= uint64(len(p.paths)) {
					return nil, ErrCorrupt
				}
				p.sortKey = append(p.sortKey, p.paths[id])
			}
		}
		p.firstKeys = make([][]byte, 0, nBlocks)
		for i := uint64(0); i < nBlocks; i++ {
			p.firstKeys = append(p.firstKeys, sr.bytes(sr.uvarint()))
		}
		p.lastKey = sr.bytes(sr.uvarint())
		if sr.bad || !p.readKeyStats(&sr, int(nBlocks)) || len(sr.buf) != 0 {
			return nil, ErrCorrupt
		}
	}

	// 6. SEC_COUNTS (optional).
	if has[secCounts] {
		countsPayload, _, err := decodeSectionPayload(footer, sec[secCounts], acctPtr, false)
		if err != nil {
			return nil, err
		}
		cr := reader{buf: countsPayload}
		if !p.readCounts(&cr) || len(cr.buf) != 0 {
			return nil, ErrCorrupt
		}
	}

	// 7. SEC_TIME_COUNTS (optional; stays Zstd-compressed until first use).
	if has[secTimeCounts] {
		tc := sec[secTimeCounts]
		p.timeCountsRaw = footer[tc.off : tc.off+tc.storedLen]
		p.timeCountsRawLen = tc.rawLen
		p.timeCountsZstd = tc.flags&secZstd != 0
	}

	// 7b. SEC_TIME_SLICES (optional; stays Zstd-compressed until first use).
	if has[secTimeSlices] {
		ts := sec[secTimeSlices]
		p.timeSlicesRaw = footer[ts.off : ts.off+ts.storedLen]
		p.timeSlicesRawLen = ts.rawLen
		p.timeSlicesZstd = ts.flags&secZstd != 0
	}

	// 7c. SEC_PART_WORD_COUNTS (optional; stays Zstd-compressed until first use).
	if has[secPartWordCounts] {
		wc := sec[secPartWordCounts]
		p.wordCountsRaw = footer[wc.off : wc.off+wc.storedLen]
		p.wordCountsRawLen = wc.rawLen
		p.wordCountsZstd = wc.flags&secZstd != 0
	}

	// 7d. SEC_PART_INT_SUMS (optional; stays Zstd-compressed until first use).
	if has[secPartIntSums] {
		is := sec[secPartIntSums]
		p.intSumsRaw = footer[is.off : is.off+is.storedLen]
		p.intSumsRawLen = is.rawLen
		p.intSumsZstd = is.flags&secZstd != 0
	}

	// 8. SEC_DICTIONARIES (required if IncompatPartDict, optional for tried).
	if has[secDictionaries] {
		dictPayload, releaseDict, err := decodeSectionPayload(footer, sec[secDictionaries], acctPtr, true)
		if err != nil {
			return nil, err
		}
		dr := reader{buf: dictPayload}
		ok := p.readDictionaries(&dr, dirsOff) && len(dr.buf) == 0
		if releaseDict != nil {
			releaseDict()
		}
		if !ok {
			return nil, ErrCorrupt
		}
		if len(p.dicts) > 0 && tr.incompatFlags&IncompatPartDict == 0 {
			return nil, ErrCorrupt
		}
	}

	// 9. SEC_NUM_RANGES (optional).
	if has[secNumRanges] {
		numPayload, releaseNum, err := decodeSectionPayload(footer, sec[secNumRanges], acctPtr, true)
		if err != nil {
			return nil, err
		}
		nr := reader{buf: numPayload}
		ok := p.readNumRanges(&nr, int(nBlocks))
		if releaseNum != nil {
			releaseNum()
		}
		if !ok {
			return nil, ErrCorrupt
		}
	}

	// 10. SEC_COLUMN_KINDS (optional; lock-free cold CachedKinds).
	if has[secColumnKinds] {
		kindsPayload, releaseKinds, err := decodeSectionPayload(footer, sec[secColumnKinds], acctPtr, true)
		if err != nil {
			return nil, err
		}
		valid := len(kindsPayload) == len(p.paths)
		for _, k := range kindsPayload {
			if k&^validColumnKindsMask != 0 {
				valid = false

				break
			}
		}
		if valid {
			p.footerKinds = bytes.Clone(kindsPayload)
		}
		if releaseKinds != nil {
			releaseKinds()
		}
		if !valid {
			return nil, ErrCorrupt
		}
	}

	if has[secTimeFolds] {
		d := sec[secTimeFolds]
		if d.flags != 0 || !p.readTimeFolds(footer[d.off:][:d.storedLen]) {
			return nil, ErrCorrupt
		}
	}

	// 11. Validate block index and filter placement across stripes.
	// The filters of a group's blocks fill every stripe, those of one
	// column side by side; group, filter and filled walk them to check
	// that, and first is the first filter of the group.
	group, filter, first, filled := 0, 0, 0, uint64(0)
	var order []int32
	for i := 0; i < p.NumBlocks(); i++ {
		e := p.index[i*indexEntrySize:]
		start, size := binary.LittleEndian.Uint64(e[20:]), uint64(binary.LittleEndian.Uint32(e[28:]))
		dirOff, dirLen := uint64(binary.LittleEndian.Uint32(e[40:])), uint64(binary.LittleEndian.Uint32(e[44:]))
		if start < headerSize || start > dirsOff || size > dirsOff-start ||
			dirOff > dirsLen || dirLen > dirsLen-dirOff {
			return nil, ErrCorrupt
		}
		if len(p.groups) == 0 {
			continue
		}
		if filled == p.groups[group].stripe && group+1 < len(p.groups) {
			if order = p.placed(order, first, filter); order == nil {
				return nil, ErrCorrupt
			}
			group, filled, first = group+1, 0, filter
		}
		g, end := &p.groups[group], len(p.filters)/filterEntrySize
		if len(e) > indexEntrySize {
			end = min(end, int(binary.LittleEndian.Uint32(e[indexEntrySize+36:])))
		}
		if int(binary.LittleEndian.Uint32(e[32:])) != group || int(binary.LittleEndian.Uint32(e[36:])) != filter || end <= filter {
			return nil, ErrCorrupt
		}
		seenStr, seenShared, seenNum := false, false, false
		seenNgram, seenSharedNgram := false, false
		for ; filter < end; filter++ {
			f := p.filters[filter*filterEntrySize:]
			path, pieces := binary.LittleEndian.Uint32(f), uint64(binary.LittleEndian.Uint32(f[8:]))
			kind, cells, flags := vec.Kind(f[4]), uint64(1)<<min(f[5], 63), f[6]
			own := uint64(path) < uint64(len(p.paths)) && (kind == vec.KindString || kind == vec.KindVariant)
			shared := path == noPath && kind == 0
			isNgram := flags&filterNgram != 0
			var badOrder, badFlags bool
			if isNgram {
				badOrder = !seenStr || (!own && !shared) || (own && seenSharedNgram) || (shared && seenSharedNgram)
				badFlags = flags&^(filterNgram|filterCharsOnly) != 0
				seenNgram = true
				seenSharedNgram = seenSharedNgram || shared
			} else {
				num := path == noPath && kind == vec.KindInt
				badOrder = seenNgram || (!own && !shared && !num) ||
					(own && (seenShared || seenNum)) || (shared && (seenShared || seenNum)) || (num && (seenNum || !seenStr))
				if num {
					badFlags = flags != 0
				} else {
					badFlags = flags != filterPrefix4
				}
				seenStr = seenStr || own || shared
				seenShared = seenShared || shared
				seenNum = seenNum || num
			}
			// The cells of a filter fill its pieces evenly.
			if badOrder || f[5] > 31 || badFlags || f[7] != 0 ||
				cells%g.stripes != 0 || pieces == 0 || pieces%(cells/g.stripes) != 0 || pieces > g.stripe-filled {
				return nil, ErrCorrupt
			}
			filled += pieces
		}
		if !seenStr {
			return nil, ErrCorrupt
		}
		if i == 0 {
			p.hasNgrams = seenNgram
		} else if seenNgram != p.hasNgrams {
			return nil, ErrCorrupt
		}
	}
	if len(p.groups) > 0 && (group != len(p.groups)-1 || filled != p.groups[group].stripe ||
		filter != len(p.filters)/filterEntrySize || p.placed(order, first, filter) == nil) {
		return nil, ErrCorrupt
	}
	for i := int(nBlocks) - 1; i >= 0 && len(p.groups) > 0; i-- {
		g := &p.groups[p.groupOf(i)]
		g.first = int32(i)
		g.blocks++
	}

	if has[secBM25Stats] {
		payload, release, err := decodeSectionPayload(footer, sec[secBM25Stats], acctPtr, true)
		if err != nil {
			return nil, err
		}
		ok := p.readBM25(payload)
		if release != nil {
			release()
		}
		if !ok {
			return nil, ErrCorrupt
		}
	}

	// 12. SEC_SHARED_WORDS (required when IncompatSharedWordIndex is set).
	if has[secSharedWords] {
		swPayload, releaseSW, err := decodeSectionPayload(footer, sec[secSharedWords], acctPtr, true)
		if err != nil {
			return nil, err
		}
		ok := p.readSharedWords(swPayload, int(nBlocks))
		if releaseSW != nil {
			releaseSW()
		}
		if !ok {
			return nil, ErrCorrupt
		}
	}

	// 13. SEC_RECENT (optional).
	if has[secRecent] {
		recentPayload, releaseRecent, err := decodeSectionPayload(footer, sec[secRecent], acctPtr, true)
		if err != nil {
			return nil, err
		}
		ok := p.readRecentSection(recentPayload, dirsOff+dirsLen, tr.footerOff, baseOff, buf)
		if releaseRecent != nil {
			releaseRecent()
		}
		if !ok {
			return nil, ErrCorrupt
		}
	}

	// 14. SEC_BLOB_TIER (required iff IncompatBlobTier).
	if has[secBlobTier] {
		blobPayload, releaseBlob, err := decodeSectionPayload(footer, sec[secBlobTier], acctPtr, true)
		if err != nil {
			return nil, err
		}
		meta, berr := decodeBlobTierSection(blobPayload, dirsOff)
		if releaseBlob != nil {
			releaseBlob()
		}
		if berr != nil {
			return nil, ErrCorrupt
		}
		p.blob = &partBlobState{
			tier:  meta,
			sound: make([]atomic.Pointer[blobSoundBits], 64*len(p.sound)),
		}
	}

	required := tr.incompatFlags&IncompatZstdDicts != 0
	if has[secZstdDicts] {
		d := sec[secZstdDicts]
		if d.flags&secZstd != 0 || (d.flags&secRequired != 0) != required ||
			p.readZstdDicts(footer[d.off:uint64(d.off)+uint64(d.storedLen)], required) != nil {
			return nil, ErrCorrupt
		}
	} else if required {
		return nil, ErrCorrupt
	}
	return p, nil
}

// readSharedWords decodes and validates SEC_SHARED_WORDS (one entry per block)
// against each filter group's (noPath, 0) word-index span and extends the
// part's WordIndex verification bitsets with one slot per block.
func (p *Part) readSharedWords(payload []byte, nBlocks int) bool {
	sr := reader{buf: payload}
	locs := make([]sharedWordLoc, nBlocks)
	groupDirs := make([]uint64, len(p.groups))
	groupLists := make([]uint64, len(p.groups))
	anyShared := false
	for i := range nBlocks {
		dLen := sr.uvarint()
		if sr.bad {
			return false
		}
		if dLen == 0 {
			continue
		}
		dOff := sr.uvarint()
		lOff := sr.uvarint()
		lLen := sr.uvarint()
		if sr.bad || dLen < indexTrailer || dLen > math.MaxUint32 ||
			lLen == 0 || lLen > math.MaxUint32 || dLen+lLen > math.MaxUint32 ||
			dOff > math.MaxUint32 || lOff > math.MaxUint32 {
			return false
		}
		gi := p.groupOf(i)
		grp := &p.groups[gi]
		_, col := grp.findWordCol(noPath, 0)
		if col == nil ||
			dOff < col.dirsOff || dOff > col.dirsOff+col.dirsLen || dLen > col.dirsOff+col.dirsLen-dOff ||
			lOff < col.listsOff || lOff > col.listsOff+col.listsLen || lLen > col.listsLen {
			return false
		}
		locs[i] = sharedWordLoc{
			dirOff:   uint32(dOff),
			dirLen:   uint32(dLen),
			listsOff: uint32(lOff),
			listsLen: uint32(lLen),
		}
		groupDirs[gi] += dLen
		groupLists[gi] += lLen
		anyShared = true
	}
	if sr.bad || len(sr.buf) != 0 || !anyShared {
		return false
	}
	for gi := range p.groups {
		_, col := p.groups[gi].findWordCol(noPath, 0)
		if col == nil {
			if groupDirs[gi] != 0 || groupLists[gi] != 0 {
				return false
			}
		} else if groupDirs[gi] != col.dirsLen || groupLists[gi] != col.listsLen {
			return false
		}
	}
	p.sharedWords = locs
	p.sharedWordSlotBase = uint32(len(p.sound) * 64)
	extraWords := (nBlocks + 63) / 64
	p.soundIndex = make([]atomic.Uint64, len(p.sound)+extraWords)
	p.soundLists = make([]atomic.Uint64, len(p.sound)+extraWords)
	p.soundListSecs = make([]atomic.Uint32, int(p.sharedWordSlotBase)+nBlocks)

	return true
}

// GroupOf returns the filter group index of block i, or -1 if the part has no
// filter groups.
func (p *Part) GroupOf(i int) int {
	if len(p.groups) == 0 {
		return -1
	}

	return p.groupOf(i)
}

// groupOf returns the number of the filter group of block i.
func (p *Part) groupOf(i int) int {
	return int(binary.LittleEndian.Uint32(p.index[i*indexEntrySize+32:]))
}

// placed checks that the filters first to end, those of one group, lie in
// every stripe in the order of their columns and, within a column, of their
// blocks, each after the pieces of those before it. It returns order, its
// scratch, or nil when they do not.
func (p *Part) placed(order []int32, first, end int) []int32 {
	order = order[:0]
	for f := first; f < end; f++ {
		order = append(order, int32(f))
	}
	slices.SortStableFunc(order, func(a, b int32) int {
		x, y := p.filters[int(a)*filterEntrySize:], p.filters[int(b)*filterEntrySize:]

		return cmp.Or(
			cmp.Compare(x[6]&filterNgram, y[6]&filterNgram),
			cmp.Compare(binary.LittleEndian.Uint32(x), binary.LittleEndian.Uint32(y)),
			cmp.Compare(x[4], y[4]),
		)
	})
	before := uint32(0)
	for _, f := range order {
		e := p.filters[int(f)*filterEntrySize:]
		if binary.LittleEndian.Uint32(e[12:]) != before {
			return nil
		}
		before += binary.LittleEndian.Uint32(e[8:])
	}
	if order == nil {
		order = []int32{}
	}

	return order
}

// readKeyStats reads the key statistics of every block and reports whether
// they can be true.
func (p *Part) readKeyStats(r *reader, blocks int) bool {
	k := len(p.sortKey)
	if k == 0 {
		return true
	}
	p.keyStats = make([]uint32, 0, blocks*(k+1))
	for i := 0; i < blocks && !r.bad; i++ {
		shared := r.uvarint()
		if shared > uint64(k) || (i == 0 && shared != 0) {
			return false
		}
		p.keyStats = append(p.keyStats, uint32(shared))
		rows, _, _ := p.BlockStats(i)
		prev := uint64(1)
		for d := 0; d < k; d++ {
			runs := r.uvarint()
			if runs < prev || runs > uint64(rows) {
				return false
			}
			p.keyStats = append(p.keyStats, uint32(runs))
			prev = runs
		}
	}

	return !r.bad
}

// KeyShared returns how many leading sort key columns the first row of block
// i shares with the row before it in the part, zero for the first block.
func (p *Part) KeyShared(i int) int { return int(p.keyStats[i*(len(p.sortKey)+1)]) }

// KeyRuns returns the number of distinct values that the first depth sort
// key columns take in block i.
func (p *Part) KeyRuns(i, depth int) int {
	if depth == 0 {
		return 1
	}

	return int(p.keyStats[i*(len(p.sortKey)+1)+depth])
}

// FirstBound returns the inclusive lower (sort key, timestamp) bound of p.
// For an empty or nil part it returns the zero Bound.
func (p *Part) FirstBound() Bound {
	if p == nil || p.Rows == 0 {
		return Bound{}
	}
	if len(p.firstKeys) > 0 && len(p.firstKeys[0]) > 0 {
		_, minT, _ := p.BlockStats(0)
		return Bound{Key: p.firstKeys[0], Time: minT, HasTime: true}
	}
	return Bound{Time: p.MinTime, HasTime: true}
}

// LastBound returns the inclusive upper (sort key, timestamp) bound of p.
// For an empty or nil part it returns the zero Bound.
func (p *Part) LastBound() Bound {
	if p == nil || p.Rows == 0 {
		return Bound{}
	}
	if len(p.lastKey) > 0 {
		_, _, maxT := p.BlockStats(p.NumBlocks() - 1)
		return Bound{Key: p.lastKey, Time: maxT, HasTime: true}
	}
	return Bound{Time: p.MaxTime, HasTime: true}
}

// SetBlockData makes the part read the column chunks of its blocks and the
// pages of its token filters from data, which holds the same bytes as the
// data it was opened on; a part mapped from a file gives the two mappings
// advice of their own, since chunks and filter pages are read one here and
// one there and everything else side by side.
func (p *Part) SetBlockData(data []byte) {
	if len(data) == len(p.data) {
		p.blocks = data
		for _, d := range p.dicts {
			if d != nil {
				d.bind(data)
			}
		}
	}
}

// Detach copies what locates blocks, filters and keys out of the part's
// data, and the directory of each block when it is first opened, so that
// finding a block reads the data no more; a part mapped from a file then
// keeps its index in memory whatever becomes of the file's pages.
func (p *Part) Detach() {
	p.index, p.filters = bytes.Clone(p.index), bytes.Clone(p.filters)
	if p.timeCountsRaw != nil {
		p.timeCountsRaw = bytes.Clone(p.timeCountsRaw)
	}
	if p.timeCounts != nil {
		p.timeCounts = bytes.Clone(p.timeCounts)
	}
	if p.timeSlicesRaw != nil {
		p.timeSlicesRaw = bytes.Clone(p.timeSlicesRaw)
	}
	if p.wordCountsRaw != nil {
		p.wordCountsRaw = bytes.Clone(p.wordCountsRaw)
	}
	if p.intSumsRaw != nil {
		p.intSumsRaw = bytes.Clone(p.intSumsRaw)
	}
	size := len(p.lastKey)
	for _, k := range p.firstKeys {
		size += len(k)
	}
	keys := make([]byte, 0, size)
	for i, k := range p.firstKeys {
		keys = append(keys, k...)
		p.firstKeys[i] = keys[len(keys)-len(k) : len(keys) : len(keys)]
	}
	keys = append(keys, p.lastKey...)
	p.lastKey = keys[len(keys)-len(p.lastKey):]
	p.dirHeld = make([]atomic.Uint64, (p.NumBlocks()+63)/64)
	p.detached = true
}

const (
	dirSlabSize       = 64 << 10
	dirReadAheadBytes = 128 << 10
	// dirReadAheadThreshold is the number of uncached block directories
	// opened in one part before advising 128 KiB directory windows, so
	// selective 1-2 block queries (head/tail/probe) trigger zero directory
	// read-ahead.
	dirReadAheadThreshold = 2
)

type dirEntryLoc struct {
	slabIdx uint32
	off     uint32
	length  uint32
}

type dirSlab struct {
	buf []byte
}

type dirSlabPage struct {
	slabs [256]atomic.Pointer[dirSlab]
}

type dirSlabTable struct {
	locs  []dirEntryLoc
	pages [512]atomic.Pointer[dirSlabPage]
}

func (p *Part) detachedDir(i int) []byte {
	tbl := p.dirSlabs.Load()
	loc := tbl.locs[i]
	slab := tbl.pages[loc.slabIdx>>8].Load().slabs[loc.slabIdx&255].Load()

	return slab.buf[loc.off : loc.off+loc.length]
}

// storeDetachedDir appends verified directory bytes for block i into the
// current 64 KiB slab. Caller must hold p.dirMu.
func (p *Part) storeDetachedDir(i int, raw []byte) []byte {
	tbl := p.dirSlabs.Load()
	if tbl == nil {
		tbl = &dirSlabTable{locs: make([]dirEntryLoc, p.NumBlocks())}
		p.dirSlabs.Store(tbl)
	}
	need := len(raw)
	if p.dirCur == nil || need > len(p.dirCur.buf)-p.dirCurOff {
		slabIdx := p.dirSlabCount
		p.dirSlabCount++
		slab := &dirSlab{buf: make([]byte, max(dirSlabSize, need))}
		pageIdx := slabIdx >> 8
		pg := tbl.pages[pageIdx].Load()
		if pg == nil {
			pg = new(dirSlabPage)
			tbl.pages[pageIdx].Store(pg)
		}
		pg.slabs[slabIdx&255].Store(slab)
		p.dirCur = slab
		p.dirCurIdx = slabIdx
		p.dirCurOff = 0
	}
	off := p.dirCurOff
	dst := p.dirCur.buf[off : off+need]
	copy(dst, raw)
	p.dirCurOff = off + need
	tbl.locs[i] = dirEntryLoc{slabIdx: p.dirCurIdx, off: uint32(off), length: uint32(need)}

	return dst
}

// adviseDirWindow advises a 128 KiB window of p.dirs through dirReadAhead
// once more than dirReadAheadThreshold uncached block directories have been
// opened in this part.
func (p *Part) adviseDirWindow(off uint32) {
	if p.dirReadAhead == nil || len(p.dirAdvised) == 0 {
		return
	}
	if p.dirOpens.Add(1) <= dirReadAheadThreshold {
		return
	}
	win := uint64(off) / dirReadAheadBytes
	word, bit := &p.dirAdvised[win>>6], uint64(1)<<(win&63)
	if word.Load()&bit != 0 {
		return
	}
	if word.Or(bit)&bit != 0 {
		return
	}
	from := win * dirReadAheadBytes
	to := min(from+dirReadAheadBytes, uint64(p.dirsLen))
	if to > from {
		p.dirReadAhead(p.dirsOff+int(from), int(to-from))
	}
}

// directory returns the column directory of block i, whose index entry is
// e, once its checksum holds. A detached part faults and CRC-checks the
// directory outside dirMu and stores verified bytes in 64 KiB slabs on demand.
func (p *Part) directory(i int, e []byte) ([]byte, error) {
	return p.directoryCtx(context.Background(), i, e)
}

func (p *Part) directoryCtx(ctx context.Context, i int, e []byte) ([]byte, error) {
	off := binary.LittleEndian.Uint32(e[40:])
	end := off + binary.LittleEndian.Uint32(e[44:])
	wantCRC := binary.LittleEndian.Uint32(e[48:])
	if p.dirs == nil {
		if p.source == nil {
			return nil, ErrCorrupt
		}
		held, bit := &p.dirHeld[i>>6], uint64(1)<<(uint(i)&63)
		if held.Load()&bit != 0 {
			return p.detachedDir(i), nil
		}
		view, err := p.pinRangeChecked(ctx, int64(p.dirsOff)+int64(off), int64(end-off), wantCRC)
		if err != nil {
			return nil, err
		}
		p.dirMu.Lock()
		if held.Load()&bit != 0 {
			p.dirMu.Unlock()
			view.Release()

			return p.detachedDir(i), nil
		}
		dst := p.storeDetachedDir(i, view.Data)
		held.Or(bit)
		p.dirMu.Unlock()
		view.Release()

		return dst, nil
	}
	if !p.detached {
		p.adviseDirWindow(off)
		if crc32.Checksum(p.dirs[off:end], castagnoli) != wantCRC {
			return nil, ErrCorrupt
		}

		return p.dirs[off:end], nil
	}
	held, bit := &p.dirHeld[i>>6], uint64(1)<<(uint(i)&63)
	if held.Load()&bit != 0 {
		return p.detachedDir(i), nil
	}
	p.adviseDirWindow(off)
	raw := p.dirs[off:end]
	if crc32.Checksum(raw, castagnoli) != wantCRC {
		return nil, ErrCorrupt
	}
	p.dirMu.Lock()
	if held.Load()&bit != 0 {
		p.dirMu.Unlock()

		return p.detachedDir(i), nil
	}
	dst := p.storeDetachedDir(i, raw)
	held.Or(bit)
	p.dirMu.Unlock()

	return dst, nil
}

// FooterKinds returns the immutable per-path kind bitmask slice from
// SEC_COLUMN_KINDS, or nil when the part footer does not carry it.
func (p *Part) FooterKinds() []uint8 { return p.footerKinds }

// CachedKinds reports the physical kinds of pathID (one bit per vec.Kind).
// When the part footer carries SEC_COLUMN_KINDS, this is a lock-free slice
// lookup available immediately on cold parts without touching block
// directories; otherwise it falls back to collecting kinds once all detached
// block directories are in memory.
func (p *Part) CachedKinds(pathID uint32) (uint8, bool) {
	if p.footerKinds != nil {
		if uint64(pathID) >= uint64(len(p.footerKinds)) {
			return 0, false
		}

		return p.footerKinds[pathID], true
	}
	if !p.detached {
		return 0, false
	}
	for i := range p.dirHeld {
		n := min(64, p.NumBlocks()-64*i)
		if p.dirHeld[i].Load() != ^uint64(0)>>(64-n) {
			return 0, false
		}
	}
	p.kindsOnce.Do(p.collectKinds)
	if uint64(pathID) >= uint64(len(p.dirKinds)) {
		return 0, false
	}

	return p.dirKinds[pathID], true
}

// HasColumnKind reports whether block i holds a column of (pathID, kind),
// checking CachedKinds first and otherwise binary-searching block i's column
// directory without touching block chunk bytes.
func (p *Part) HasColumnKind(i int, pathID uint32, kind vec.Kind) (bool, error) {
	return p.HasColumnKindContext(context.Background(), i, pathID, kind)
}

// HasColumnKindContext is HasColumnKind bound to ctx for remote part reads.
func (p *Part) HasColumnKindContext(ctx context.Context, i int, pathID uint32, kind vec.Kind) (bool, error) {
	if kinds, ok := p.CachedKinds(pathID); ok && kinds&(1<<kind) == 0 {
		return false, nil
	}
	e := p.index[i*indexEntrySize:]
	dir, err := p.directoryCtx(ctx, i, e)
	if err != nil {
		return false, err
	}
	n, size := binary.Uvarint(dir)
	if size <= 0 || n > uint64(len(dir)-size)/dirEntrySize {
		return false, ErrCorrupt
	}
	ents := dir[size : size+int(n)*dirEntrySize]
	want := uint64(pathID)<<8 | uint64(kind)
	lo, hi := 0, int(n)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		ent := ents[mid*dirEntrySize:]
		got := uint64(binary.LittleEndian.Uint32(ent))<<8 | uint64(ent[4])
		if got < want {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == int(n) {
		return false, nil
	}
	ent := ents[lo*dirEntrySize:]

	return uint64(binary.LittleEndian.Uint32(ent))<<8|uint64(ent[4]) == want, nil
}

func (p *Part) collectKinds() {
	kinds := make([]uint8, len(p.paths))
	for i := range p.NumBlocks() {
		dir := p.detachedDir(i)
		n, head := binary.Uvarint(dir)
		if head <= 0 || n > uint64(len(dir)-head)/dirEntrySize {
			return
		}
		entries := dir[head:]
		for range n {
			path, kind := binary.LittleEndian.Uint32(entries), vec.Kind(entries[4])
			if uint64(path) >= uint64(len(kinds)) || kind > vec.KindVariant {
				return
			}
			kinds[path] |= 1 << kind
			entries = entries[dirEntrySize:]
		}
	}
	p.dirKinds = kinds
}

// Close releases any cached remote SectionViews and metadata memory held by
// the part (such as pinned dictionary DictMetaTail views). It is idempotent.
func (p *Part) Close() error {
	if p.zdicts != nil {
		p.closeZstdDicts()
	}
	for _, d := range p.dicts {
		if d != nil {
			d.close()
		}
	}
	if p.recent != nil {
		if small := p.recent.part.Load(); small != nil {
			_ = small.Close()
		}
	}
	if bs := p.blob; bs != nil {
		bs.srcMu.Lock()
		owned := bs.sourceOwned
		bsrc := bs.source
		bs.source = nil
		bs.direct = nil
		bs.sourceOwned = false
		bs.srcMu.Unlock()
		if owned && bsrc != nil {
			_ = bsrc.Close()
		}
	}

	return nil
}

// SetReadAhead makes the part announce the bytes it is about to read, as an
// offset and a length in its block mapping, to fn, which a part mapped from a
// file uses to have them read in one request.
func (p *Part) SetReadAhead(fn func(off, n int)) {
	if fn != nil {
		if p.advisedPages == nil && len(p.soundPages) > 0 {
			p.advisedPages = make([]atomic.Uint64, len(p.soundPages))
		}
		if p.advisedListSecs == nil && len(p.soundListSecs) > 0 {
			p.advisedListSecs = make([]atomic.Uint32, len(p.soundListSecs))
		}
	}
	p.readAhead = fn
	for _, d := range p.dicts {
		if d != nil {
			d.readAhead = fn
		}
	}
}

// HasLocalReadAhead reports whether p holds local block bytes with a read-ahead
// callback configured.
func (p *Part) HasLocalReadAhead() bool {
	return p != nil && p.blocks != nil && p.readAhead != nil
}

// AdvisePartSpans sorts and coalesces part-absolute byte ranges within
// CoalesceGap and announces them through p's read-ahead callback.
func (p *Part) AdvisePartSpans(spans [][2]uint64) {
	if !p.HasLocalReadAhead() || len(spans) == 0 {
		return
	}
	gap := uint64(p.coalesceGap())
	if len(spans) > 1 {
		slices.SortFunc(spans, func(x, y [2]uint64) int { return cmp.Compare(x[0], y[0]) })
	}
	for i := 0; i < len(spans); {
		from, to := spans[i][0], spans[i][1]
		for i++; i < len(spans) && spans[i][0] <= to+gap; i++ {
			to = max(to, spans[i][1])
		}
		if to > from {
			p.readAhead(int(from), int(to-from))
		}
	}
}

// AdviseExactPartSpans announces pre-coalesced part-absolute byte ranges
// directly through p's read-ahead callback without bridging gaps between spans.
func (p *Part) AdviseExactPartSpans(spans [][2]uint64) {
	if !p.HasLocalReadAhead() {
		return
	}
	for _, s := range spans {
		if s[1] > s[0] {
			p.readAhead(int(s[0]), int(s[1]-s[0]))
		}
	}
}

// SetDirReadAhead sets the callback used to advise 128 KiB windows of block
// directories on the directory mapping once more than two uncached block
// directories are opened in the part.
func (p *Part) SetDirReadAhead(fn func(off, n int)) {
	p.dirReadAhead = fn
}

// minReadAhead is the size from which a chunk is announced; smaller ones
// are a fault or two either way.
const minReadAhead = 8 << 10

// Ordered reports whether the rows are ordered by SortKey and then by
// timestamp.
func (p *Part) Ordered() bool { return p.ordered }

// SortKey returns the paths an ordered part is ordered by.
func (p *Part) SortKey() []string { return p.sortKey }

// Size returns the part's size in bytes.
func (p *Part) Size() int { return int(p.totalSize) }

// FilterBytes returns the bytes of the part's token filters.
func (p *Part) FilterBytes() int64 {
	var n int64
	for i := range p.groups {
		n += int64(p.groups[i].size)
	}

	return n
}

// HasNgrams reports whether the part carries per-block n-gram filters.
func (p *Part) HasNgrams() bool { return p.hasNgrams }

// NgramBytes returns the payload bytes of the part's n-gram token filters.
func (p *Part) NgramBytes() int64 {
	if !p.hasNgrams || len(p.groups) == 0 {
		return 0
	}
	var n int64
	for b := 0; b < p.NumBlocks(); b++ {
		g, first, end := p.blockFilters(b)
		for f := first; f < end; f++ {
			if p.filters[f*filterEntrySize+6]&filterNgram != 0 {
				n += int64(p.filterBlocks(g, f)) * tokenfilter.BlockBytes
			}
		}
	}

	return n
}

// Shares reports whether the part has a dictionary, so that blocks of it
// may store columns as its codes.
func (p *Part) Shares() bool { return len(p.dicts) != 0 }

// NumBlocks returns the number of blocks.
func (p *Part) NumBlocks() int { return len(p.index) / indexEntrySize }

// NoWords reports whether the token filters leave out the strings of the
// path with this id, which free-text search does not look at; a filter
// then admits every token of the path.
func (p *Part) NoWords(pathID uint32) bool {
	return int(pathID) < len(p.noWords) && p.noWords[pathID]
}

// Paths returns the column paths; a path's position is its id in this part.
func (p *Part) Paths() []string { return p.paths }

func (p *Part) buildObjects() {
	p.objectsOnce.Do(func() {
		counts := map[string]int{}
		total := 0
		for _, full := range p.paths {
			for i := 0; i < len(full); i++ {
				if full[i] == '.' {
					counts[full[:i]]++
					total++
				}
			}
		}
		ids := make([]uint32, total)
		p.objects = make(map[string][]uint32, len(counts))
		off := 0
		for prefix, n := range counts {
			p.objects[prefix] = ids[off : off : off+n]
			off += n
		}
		for id, full := range p.paths {
			for i := 0; i < len(full); i++ {
				if full[i] == '.' {
					prefix := full[:i]
					p.objects[prefix] = append(p.objects[prefix], uint32(id))
				}
			}
		}
	})
}

// ObjectPaths returns the path ids of the columns that hold members of the
// object at path, in ascending order.
func (p *Part) ObjectPaths(path string) []uint32 {
	p.buildObjects()

	return p.objects[path]
}

// HasObject reports whether a column of the part holds a member of the
// object at path.
func (p *Part) HasObject(path string) bool {
	return len(p.ObjectPaths(path)) > 0
}

// PathID returns the id of path in this part.
func (p *Part) PathID(path string) (uint32, bool) {
	id, ok := p.ids[path]

	return id, ok
}

// HasRest reports whether this part carries a _rest overflow column without
// hashing into the path map.
func (p *Part) HasRest() bool { return p.hasRest }

// RestPathID returns the path id of the _rest overflow column if present.
func (p *Part) RestPathID() (uint32, bool) { return p.restID, p.hasRest }

// BlockStats returns the row count and time bounds of block i without
// touching the block itself.
func (p *Part) BlockStats(i int) (rows int, minTime, maxTime int64) {
	e := p.index[i*indexEntrySize:]

	return int(binary.LittleEndian.Uint32(e)),
		int64(binary.LittleEndian.Uint64(e[4:])),
		int64(binary.LittleEndian.Uint64(e[12:]))
}

// BlockBytes returns the stored byte length of block i without touching it.
func (p *Part) BlockBytes(i int) int {
	return int(binary.LittleEndian.Uint32(p.index[i*indexEntrySize+28:]))
}

// AdviseDirs asks for the block directories of [first, end) when any of them
// is not already held on the heap.
func (p *Part) AdviseDirs(first, end int) {
	fn := p.dirReadAhead
	if fn == nil {
		fn = p.readAhead
	}
	remote := fn == nil && p.blocks == nil && p.source != nil
	if fn == nil && !remote {
		return
	}
	first = max(first, 0)
	end = min(end, p.NumBlocks())
	if first >= end {
		return
	}
	if p.detached {
		missing := false
		for i := first; i < end; i++ {
			if p.dirHeld[i>>6].Load()&(uint64(1)<<(uint(i)&63)) == 0 {
				missing = true

				break
			}
		}
		if !missing {
			return
		}
	}
	minOff := uint32(math.MaxUint32)
	maxEnd := uint32(0)
	for i := first; i < end; i++ {
		e := p.index[i*indexEntrySize:]
		off := binary.LittleEndian.Uint32(e[40:])
		stop := off + binary.LittleEndian.Uint32(e[44:])
		minOff = min(minOff, off)
		maxEnd = max(maxEnd, stop)
	}
	if maxEnd > minOff {
		if remote {
			p.source.PrefetchRanges(context.Background(), []ByteRange{{
				Off: int64(p.dirsOff) + int64(minOff),
				Len: int64(maxEnd - minOff),
			}})
		} else {
			fn(p.dirsOff+int(minOff), int(maxEnd-minOff))
		}
	}
}

// AdviseBlocks asks for the stored block spans of [first, end) in coalesced
// sequential runs, ignoring prior per-column advice bits so pages evicted by
// the kernel are prefetched again ahead of a merge.
func (p *Part) AdviseBlocks(first, end int) {
	remote := p.readAhead == nil && p.blocks == nil && p.source != nil
	if p.readAhead == nil && !remote {
		return
	}
	first = max(first, 0)
	end = min(end, p.NumBlocks())
	if first >= end {
		return
	}
	p.AdviseDirs(first, end)
	gap := int(p.coalesceGap())
	runStart, runEnd := -1, -1
	var ranges []ByteRange
	emit := func(off, n int) {
		if remote {
			ranges = append(ranges, ByteRange{Off: int64(off), Len: int64(n)})
		} else {
			p.readAhead(off, n)
		}
	}
	for i := first; i < end; i++ {
		e := p.index[i*indexEntrySize:]
		start := int(binary.LittleEndian.Uint64(e[20:]))
		stop := start + int(binary.LittleEndian.Uint32(e[28:]))
		if stop <= start {
			continue
		}
		if runStart >= 0 && start >= runStart && start <= runEnd+gap {
			runEnd = max(runEnd, stop)

			continue
		}
		if runStart >= 0 {
			emit(runStart, runEnd-runStart)
		}
		runStart, runEnd = start, stop
	}
	if runStart >= 0 {
		emit(runStart, runEnd-runStart)
	}
	if remote && len(ranges) > 0 {
		p.source.PrefetchRanges(context.Background(), ranges)
	}
}

// AdviseFilterGroups asks for the token-filter groups of [firstBlock,
// endBlock) whose group index exceeds afterGroup, and returns the highest
// group index advised.
func (p *Part) AdviseFilterGroups(firstBlock, endBlock, afterGroup int) int {
	remote := p.readAhead == nil && p.blocks == nil && p.source != nil
	if (p.readAhead == nil && !remote) || len(p.groups) == 0 {
		return afterGroup
	}
	firstBlock = max(firstBlock, 0)
	endBlock = min(endBlock, p.NumBlocks())
	if firstBlock >= endBlock {
		return afterGroup
	}
	g0 := max(p.groupOf(firstBlock), afterGroup+1)
	g1 := p.groupOf(endBlock - 1)
	var ranges []ByteRange
	for g := g0; g <= g1; g++ {
		fg := &p.groups[g]
		if fg.size > 0 {
			if remote {
				ranges = append(ranges, ByteRange{Off: int64(fg.off), Len: int64(fg.size)})
			} else {
				p.readAhead(int(fg.off), int(fg.size))
			}
		}
	}
	if remote && len(ranges) > 0 {
		p.source.PrefetchRanges(context.Background(), ranges)
	}

	return max(afterGroup, g1)
}

// ColumnRef describes one column of a block.
type ColumnRef struct {
	PathID uint32
	Kind   vec.Kind
	// Count is the number of rows holding a value.
	Count int
	// MinInt and MaxInt bound an int column; MinFloat and MaxFloat bound a
	// float column, ignoring NaN.
	MinInt   int64
	MaxInt   int64
	MinFloat float64
	MaxFloat float64

	// minStrPrefix, maxStrPrefix and strMeta hold the 8-byte prefix bounds and
	// hasNumeric bit of a non-constant string column when flagStringBounds is set.
	minStrPrefix uint64
	maxStrPrefix uint64
	// singleTokenMeta holds packed 36-bit folded charMask + 14-bit tokMin +
	// 14-bit tokMax when extFlags&flagSingleToken is set.
	singleTokenMeta uint64

	enc      uint8
	flags    uint8
	extFlags uint8
	strMeta  uint8
	// bad marks a directory entry that does not describe a column.
	bad    bool
	off    uint32
	length uint32
	crc    uint32
	// head and headCRC are the bytes of the chunk of a dictionary column up
	// to its codes and their checksum, and zero for other columns.
	head, headCRC uint32
	// index is the total WordIndex bytes, indexDir its directory bytes (0 on
	// legacy parts without CompatIndexDirLen), and under IncompatGroupWordIndex
	// wordDirOff/wordListsOff/wordListsLen locate the directory and lists
	// within the block's filter group runs.
	index        uint32
	indexDir     uint32
	wordDirOff   uint32
	wordListsOff uint32
	wordListsLen uint32
	// front and frontCRC are, for a paged column, the bytes of the chunk
	// before its pages and their checksum.
	front, frontCRC uint32
	// presenceOff, presence and presenceCRC locate and check the presence
	// section of a sparse column in versions 32 and 33: at off for inline
	// presence, or ahead of the block's chunks when flagSharedPresence is
	// set. Zero in versions 30 and 31.
	presenceOff, presence, presenceCRC uint32
	// wordRows is the byte length of the trailing sampled word-rows suffix
	// when extFlags&flagWordRows is set (0 otherwise).
	wordRows uint32
	slot     uint32
	constVal []byte
}

// hasInlinePresence reports whether the column's chunk starts with an inline
// presence section.
func (c *ColumnRef) hasInlinePresence() bool {
	return c.flags&flagSparse != 0 && c.flags&flagSharedPresence == 0
}

// skipInlinePresence returns the bytes of chunk after its inline presence
// section, or chunk itself when the column has none.
func skipInlinePresence(ref *ColumnRef, chunk []byte) ([]byte, bool) {
	if !ref.hasInlinePresence() {
		return chunk, true
	}
	if uint64(ref.presence) > uint64(len(chunk)) {
		return nil, false
	}

	return chunk[ref.presence:], true
}

// Size returns the number of bytes the column takes in its block.
func (c *ColumnRef) Size() int { return int(c.length + c.index) }

// DataSize returns the number of bytes the column's chunk takes in its block,
// excluding any trailing WordIndex.
func (c *ColumnRef) DataSize() int { return int(c.length) }

// Const reports whether every present row holds the same value.
func (c *ColumnRef) Const() bool { return c.enc == encConst }

// ConstBytes returns the single value of a const string or variant column.
func (c *ColumnRef) ConstBytes() []byte { return c.constVal }

// Paged reports whether the column's text or dictionary entries are stored in
// independently decodable pages.
func (c *ColumnRef) Paged() bool { return !c.bad && c.flags&flagPaged != 0 }

// Blob reports whether the column's payload frames are stored out-of-line in
// the part's cold blob tier ([COLD REGION] or .lxblob sidecar).
func (c *ColumnRef) Blob() bool { return !c.bad && c.extFlags&flagBlob != 0 }

// HasPageFilter reports whether the paged column carries an unlisted-token
// page-mask filter at the end of its front section.
func (c *ColumnRef) HasPageFilter() bool { return !c.bad && c.flags&flagPageFilter != 0 }

// Indexed reports whether the column carries a per-block WordIndex.
func (c *ColumnRef) Indexed() bool { return !c.bad && c.index > 0 }

// Dict reports whether the block stores the column as a block-local dictionary.
func (c *ColumnRef) Dict() bool { return !c.bad && c.enc == encDict }

// Timed reports whether the block stores strings as integer-encoded values.
func (c *ColumnRef) Timed() bool { return !c.bad && c.enc == encTimed }

// NoNaN reports whether c is a float column known to hold no NaN values, so
// [MinFloat, MaxFloat] bounds every value it stores.
func (c *ColumnRef) NoNaN() bool {
	return !c.bad && c.Kind == vec.KindFloat && (c.flags&flagNoNaN != 0 || (c.enc == encConst && c.MinFloat <= c.MaxFloat))
}

// HasStringBounds reports whether c is a non-constant string column carrying
// per-block 8-byte prefix bounds and a hasNumeric bit.
func (c *ColumnRef) HasStringBounds() bool {
	return !c.bad && c.Kind == vec.KindString && c.flags&flagStringBounds != 0
}

// HasNumeric reports whether c may hold a string that parses as a number under
// IsNumericText. For constant string columns it tests ConstBytes; for legacy
// non-constant string columns without string bounds it returns true conservatively.
func (c *ColumnRef) HasNumeric() bool {
	if c.bad || c.Kind != vec.KindString {
		return false
	}
	if c.enc == encConst {
		return IsNumericText(c.constVal)
	}
	if c.flags&flagStringBounds == 0 {
		return true
	}

	return c.strMeta&strMetaHasNumeric != 0
}

// NonNumeric reports whether c is a string column proven to hold no strings
// that parse as a number under IsNumericText.
func (c *ColumnRef) NonNumeric() bool {
	if c.bad || c.Kind != vec.KindString {
		return false
	}
	if c.enc == encConst {
		return !IsNumericText(c.constVal)
	}

	return c.flags&flagStringBounds != 0 && c.strMeta&strMetaHasNumeric == 0
}

// MinStrPrefix returns the lower 8-byte prefix bound of a string column.
// Valid when HasStringBounds or Const is true.
func (c *ColumnRef) MinStrPrefix() StrPrefix {
	if c.enc == encConst {
		return MakeStrPrefix(c.constVal)
	}
	minTag, _, _, _ := unpackStrMeta(c.strMeta)

	return StrPrefix{Prefix: c.minStrPrefix, Tag: minTag}
}

// MaxStrPrefix returns the upper 8-byte prefix bound of a string column.
// Valid when HasStringBounds or Const is true.
func (c *ColumnRef) MaxStrPrefix() StrPrefix {
	if c.enc == encConst {
		return MakeStrPrefix(c.constVal)
	}
	_, maxTag, _, _ := unpackStrMeta(c.strMeta)

	return StrPrefix{Prefix: c.maxStrPrefix, Tag: maxTag}
}

type pinnedSpan struct {
	off  uint32
	end  uint32
	view SectionView
}

type groupPinnedSpan struct {
	off  uint64
	end  uint64
	view SectionView
}

const maxGroupWordDirsPin = 32 << 20

// Block reads the columns of one block and reuses its buffers between blocks,
// so it serves one goroutine at a time. Callers should call Release when done
// with a Block (or before returning it to a pool) so remote PartSource pins
// are returned promptly.
type Block struct {
	Rows    int
	MinTime int64
	MaxTime int64

	part   *Part
	index  int    // of the block in the part
	start  int    // offset of block data in the part
	length uint32 // byte length of block data in the part
	data   []byte
	ctx    context.Context
	// pins holds up to 8 block-relative SectionViews pinned from a remote
	// PartSource (zero slice allocations in the common case); extraPins holds
	// overflow spans beyond 8. Both stay empty on local mmap parts.
	pins      [8]pinnedSpan
	nPins     int
	extraPins []pinnedSpan
	// groupPins caches part-absolute remote SectionViews (such as a filter
	// group's contiguous GroupWordDirs span) across consecutive OpenBlock calls
	// within the same (part, group) until the group changes or Release is called.
	groupPart    *Part
	groupIdx     int
	groupPins    [4]groupPinnedSpan
	nGroupPins   int
	nextGroupPin int
	// dir holds one entry per column, ordered by path id and kind, and stats
	// the statistics and constant values the entries point to.
	dir   []byte
	stats []byte
	// cols[i] is decoded from entry i once bit i of parsed is set.
	cols   []ColumnRef
	parsed vec.Bitmap
	// d is the scratch of decoding, the block's own unless blocks that
	// decode one at a time share one.
	d    *decodeScratch
	ownD decodeScratch
	pos  []uint32
	// slot numbers the block's first column among the columns of the part.
	slot uint32
	// present holds the rows of a sparse column searched as it is stored.
	present vec.Column
	// spans is the scratch of Ahead, and picks holds the codes of the rows
	// that DecodeRows reads of a shared column.
	spans [][2]uint32
	picks []uint32
	// times holds the time of every row once timesRead is set, and anchors
	// the numbers of the columns that timed columns follow, as they are
	// read, which space holds, the block's own unless blocks that decode
	// one at a time share one; depth is the depth of following of the
	// column being decoded.
	times     vec.Column
	timesRead bool
	space     *anchorSpace
	ownSpace  anchorSpace
	depth     int
	// words holds the indexes of words read of the block's columns, that
	// of column wordCols[k] at k.
	words    []WordIndex
	wordCols []int32
	// sharedWords holds the block's shared small-column WordIndex once opened.
	sharedWords     WordIndex
	sharedWordsOpen bool
	// noAhead suppresses per-column readAhead when a sequential merge cursor
	// has already prefetched whole blocks ahead.
	noAhead bool
}

// SetContext binds ctx to subsequent remote PartSource reads performed
// through b.
func (b *Block) SetContext(ctx context.Context) { b.ctx = ctx }

func (b *Block) context() context.Context {
	if b.ctx != nil {
		return b.ctx
	}

	return context.Background()
}

// ReleaseBlock unpins per-block remote SectionViews and releases budgeted
// WordIndex scratch while keeping group-level pins cached for consecutive
// blocks in the same filter group.
func (b *Block) ReleaseBlock() {
	for i := range b.words {
		b.words[i].releaseMem()
	}
	b.sharedWords.releaseMem()
	if b.nPins == 0 && len(b.extraPins) == 0 {
		return
	}
	for i := 0; i < b.nPins; i++ {
		b.pins[i].view.Release()
		b.pins[i] = pinnedSpan{}
	}
	b.nPins = 0
	for i := range b.extraPins {
		b.extraPins[i].view.Release()
		b.extraPins[i] = pinnedSpan{}
	}
	b.extraPins = b.extraPins[:0]
}

func (b *Block) releaseGroupPins() {
	for i := 0; i < b.nGroupPins; i++ {
		b.groupPins[i].view.Release()
		b.groupPins[i] = groupPinnedSpan{}
	}
	b.nGroupPins = 0
	b.nextGroupPin = 0
	b.groupPart = nil
	b.groupIdx = -1
}

// Release unpins every remote SectionView currently held by b (both per-block
// and group-level pins) and releases any budgeted WordIndex scratch
// reservations. On local mmap parts without a memory budget this is a single
// predicted-taken branch with zero allocations.
func (b *Block) Release() {
	b.ReleaseBlock()
	if b.d != nil {
		b.d.clearPageCache()
	}
	if b.nGroupPins > 0 || b.groupPart != nil {
		b.releaseGroupPins()
	}
}

func (b *Block) findGroupPinned(off, end uint64) ([]byte, bool) {
	for i := 0; i < b.nGroupPins; i++ {
		s := &b.groupPins[i]
		if off >= s.off && end <= s.end {
			return s.view.Data[off-s.off : end-s.off], true
		}
	}

	return nil, false
}

func (b *Block) addGroupPin(off, end uint64, view SectionView) {
	if b.nGroupPins < len(b.groupPins) {
		b.groupPins[b.nGroupPins] = groupPinnedSpan{off: off, end: end, view: view}
		b.nGroupPins++

		return
	}
	slot := b.nextGroupPin
	b.nextGroupPin = (slot + 1) % len(b.groupPins)
	b.groupPins[slot].view.Release()
	b.groupPins[slot] = groupPinnedSpan{off: off, end: end, view: view}
}

func (b *Block) evictOverlappingGroupPins(off, end uint64) {
	w := 0
	for i := 0; i < b.nGroupPins; i++ {
		s := &b.groupPins[i]
		if s.off < end && off < s.end {
			s.view.Release()
			b.groupPins[i] = groupPinnedSpan{}

			continue
		}
		if w != i {
			b.groupPins[w] = *s
			b.groupPins[i] = groupPinnedSpan{}
		}
		w++
	}
	b.nGroupPins = w
	if b.nGroupPins == 0 {
		b.nextGroupPin = 0
	} else {
		b.nextGroupPin %= b.nGroupPins
	}
}

// pinPartSpan pins part-absolute [off, off+length) from b.part.source (reusing
// b.groupPins if already covered) and returns the slice.
func (b *Block) pinPartSpan(off, length uint64) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if b.part == nil || off > b.part.totalSize || length > b.part.totalSize-off {
		return nil, ErrCorrupt
	}
	if b.part.blocks != nil {
		return b.part.blocks[off : off+length], nil
	}
	if b.part.source == nil {
		return nil, ErrCorrupt
	}
	end := off + length
	if hit, ok := b.findGroupPinned(off, end); ok {
		return hit, nil
	}
	view, err := b.part.source.PinRange(b.context(), int64(off), int64(length))
	if err != nil {
		return nil, err
	}
	if uint64(len(view.Data)) < length {
		view.Release()

		return nil, ErrCorrupt
	}
	b.addGroupPin(off, end, view)

	return view.Data[:length], nil
}

// pinPartChecked pins part-absolute [off, off+length) and verifies it with
// check. On mismatch for a remote PartSource implementing RangeInvalidator, it
// evicts overlapping group pins, invalidates ONLY [off, off+length), and
// retries once.
func (b *Block) pinPartChecked(off, length uint64, check func([]byte) bool) ([]byte, error) {
	for attempt := range 2 {
		buf, err := b.pinPartSpan(off, length)
		if err != nil {
			return nil, err
		}
		if check(buf) {
			return buf, nil
		}
		if attempt == 0 && b.part != nil {
			if inv, ok := b.part.source.(RangeInvalidator); ok {
				b.evictOverlappingGroupPins(off, off+length)
				inv.InvalidateRange(int64(off), int64(length))

				continue
			}
		}

		return nil, ErrCorrupt
	}

	return nil, ErrCorrupt
}

// pinGroupWordDirs ensures the GroupWordDirs span for ref's (pathID, kind) in
// the block's filter group is pinned in b.groupPins (1 coalesced GET for all
// blocks of that column in the group) and returns the slice for ref's directory.
func (b *Block) pinGroupWordDirs(ref *ColumnRef) ([]byte, error) {
	p := b.part
	gi := p.groupOf(b.index)
	g := &p.groups[gi]
	dirOff := g.wordDirsOff + uint64(ref.wordDirOff)
	dirEnd := dirOff + uint64(ref.indexDir)
	if hit, ok := b.findGroupPinned(dirOff, dirEnd); ok {
		return hit, nil
	}
	_, col := g.findWordCol(ref.PathID, ref.Kind)
	if col == nil {
		return nil, ErrCorrupt
	}
	pinOff := g.wordDirsOff + col.dirsOff
	pinLen := col.dirsLen
	if pinLen > maxGroupWordDirsPin {
		winLen := min(uint64(p.maxReadSize()), g.wordDirsOff+col.dirsOff+col.dirsLen-dirOff)
		if winLen < uint64(ref.indexDir) {
			winLen = uint64(ref.indexDir)
		}
		pinOff, pinLen = dirOff, winLen
	}
	view, err := p.source.PinRange(b.context(), int64(pinOff), int64(pinLen))
	if err != nil {
		var limitErr *mem.LimitError
		if errors.As(err, &limitErr) && pinLen > uint64(ref.indexDir) {
			return b.pinPartSpan(dirOff, uint64(ref.indexDir))
		}

		return nil, err
	}
	if uint64(len(view.Data)) < pinLen {
		view.Release()

		return nil, ErrCorrupt
	}
	b.addGroupPin(pinOff, pinOff+pinLen, view)

	return view.Data[dirOff-pinOff : dirEnd-pinOff], nil
}

// span returns the block-relative byte slice [off, off+length). On local mmap
// parts (b.data != nil) this inlines to a direct slice with zero allocations
// and zero virtual dispatch.
func (b *Block) span(off, length uint32) ([]byte, error) {
	if b.data != nil {
		return b.data[off : off+length], nil
	}

	return b.pinSpan(off, length)
}

func (b *Block) hasPinned(off, end uint32) bool {
	for i := 0; i < b.nPins; i++ {
		if s := &b.pins[i]; off >= s.off && end <= s.end {
			return true
		}
	}
	for i := range b.extraPins {
		if s := &b.extraPins[i]; off >= s.off && end <= s.end {
			return true
		}
	}

	return false
}

func (b *Block) findPinned(off, end uint32) ([]byte, bool) {
	for i := 0; i < b.nPins; i++ {
		s := &b.pins[i]
		if off >= s.off && end <= s.end {
			return s.view.Data[off-s.off : end-s.off], true
		}
	}
	for i := range b.extraPins {
		s := &b.extraPins[i]
		if off >= s.off && end <= s.end {
			return s.view.Data[off-s.off : end-s.off], true
		}
	}

	return nil, false
}

func (b *Block) pinSpan(off, length uint32) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	end64 := uint64(off) + uint64(length)
	if end64 > uint64(b.length) || b.part == nil || b.part.source == nil {
		return nil, ErrCorrupt
	}
	end := uint32(end64)
	if hit, ok := b.findPinned(off, end); ok {
		return hit, nil
	}
	view, err := b.part.source.PinRange(b.context(), int64(b.start)+int64(off), int64(length))
	if err != nil {
		return nil, err
	}
	if len(view.Data) < int(length) {
		view.Release()

		return nil, ErrCorrupt
	}
	ps := pinnedSpan{off: off, end: end, view: view}
	if b.nPins < len(b.pins) {
		b.pins[b.nPins] = ps
		b.nPins++
	} else {
		b.extraPins = append(b.extraPins, ps)
	}

	return view.Data[:length], nil
}

// evictOverlappingPins releases any pinned spans intersecting [off, end) so a
// RangeInvalidator retry fetches fresh bytes from authoritative storage.
func (b *Block) evictOverlappingPins(off, end uint32) {
	w := 0
	for i := 0; i < b.nPins; i++ {
		s := &b.pins[i]
		if s.off < end && off < s.end {
			s.view.Release()
			b.pins[i] = pinnedSpan{}

			continue
		}
		if w != i {
			b.pins[w] = *s
			b.pins[i] = pinnedSpan{}
		}
		w++
	}
	b.nPins = w
	we := 0
	for i := range b.extraPins {
		s := &b.extraPins[i]
		if s.off < end && off < s.end {
			s.view.Release()
			b.extraPins[i] = pinnedSpan{}

			continue
		}
		if we != i {
			b.extraPins[we] = *s
			b.extraPins[i] = pinnedSpan{}
		}
		we++
	}
	b.extraPins = b.extraPins[:we]
}

// pinChecked pins block-relative [off, off+length) and verifies it with check.
// On mismatch for a remote PartSource implementing RangeInvalidator, it evicts
// overlapping pins, invalidates the range, and retries once.
func (b *Block) pinChecked(off, length uint32, check func([]byte) bool) ([]byte, error) {
	for attempt := range 2 {
		buf, err := b.pinSpan(off, length)
		if err != nil {
			return nil, err
		}
		if check(buf) {
			return buf, nil
		}
		if attempt == 0 && b.part != nil {
			if inv, ok := b.part.source.(RangeInvalidator); ok {
				b.evictOverlappingPins(off, off+length)
				inv.InvalidateRange(int64(b.start)+int64(off), int64(length))

				continue
			}
		}

		return nil, ErrCorrupt
	}

	return nil, ErrCorrupt
}

func (b *Block) chunk(ref *ColumnRef) ([]byte, error) {
	if b.data != nil {
		c := b.data[ref.off : ref.off+ref.length]
		if !b.checked(ref, c) {
			return nil, ErrCorrupt
		}

		return c, nil
	}

	return b.pinChecked(ref.off, ref.length, func(c []byte) bool {
		return b.checked(ref, c)
	})
}

func (b *Block) presenceSpan(ref *ColumnRef) ([]byte, error) {
	if b.data != nil {
		s := b.data[ref.presenceOff : ref.presenceOff+ref.presence]
		if !b.checkedPresence(ref, s) {
			return nil, ErrCorrupt
		}

		return s, nil
	}

	return b.pinChecked(ref.presenceOff, ref.presence, func(s []byte) bool {
		return b.checkedPresence(ref, s)
	})
}

func (b *Block) headSpan(ref *ColumnRef) ([]byte, error) {
	if b.data != nil {
		h := b.data[ref.off : ref.off+ref.head]
		if !b.checkedHead(ref, h) {
			return nil, ErrCorrupt
		}

		return h, nil
	}

	return b.pinChecked(ref.off, ref.head, func(h []byte) bool {
		return b.checkedHead(ref, h)
	})
}

func (b *Block) frontSpan(ref *ColumnRef) ([]byte, error) {
	if b.data != nil {
		f := b.data[ref.off : ref.off+ref.front]
		if !b.checkedFront(ref, f) {
			return nil, ErrCorrupt
		}

		return f, nil
	}

	return b.pinChecked(ref.off, ref.front, func(f []byte) bool {
		return b.checkedFront(ref, f)
	})
}

func (b *Block) codesSpan(ref *ColumnRef) ([]byte, error) {
	if b.data != nil {
		codes := b.data[ref.off+ref.head : ref.off+ref.length]
		if !b.checkedCodesSlice(ref, codes) {
			return nil, ErrCorrupt
		}

		return codes, nil
	}

	return b.pinChecked(ref.off+ref.head, ref.length-ref.head, func(codes []byte) bool {
		return b.checkedCodesSlice(ref, codes)
	})
}

// OpenBlock points b at block i of p. Any per-block remote pins held by b for
// a prior block are released before opening block i; group-level pins stay
// cached while consecutive OpenBlock calls remain in the same (part, group).
func (p *Part) OpenBlock(i int, b *Block) error {
	b.ReleaseBlock()
	gi := -1
	if len(p.groups) > 0 {
		gi = p.groupOf(i)
	}
	if b.groupPart != p || b.groupIdx != gi {
		if b.nGroupPins > 0 || b.groupPart != nil {
			b.releaseGroupPins()
		}
		b.groupPart = p
		b.groupIdx = gi
	}
	if p.blocks == nil {
		if p.source == nil {
			return ErrCorrupt
		}
	} else if p.dirs == nil {
		return ErrCorrupt
	}
	e := p.index[i*indexEntrySize:]
	b.Rows, b.MinTime, b.MaxTime = p.BlockStats(i)
	start := binary.LittleEndian.Uint64(e[20:])
	length := binary.LittleEndian.Uint32(e[28:])
	b.part, b.index, b.start, b.length = p, i, int(start), length
	if p.blocks != nil {
		b.data = p.blocks[start : start+uint64(length)]
	} else {
		b.data = nil
	}
	dir, err := p.directoryCtx(b.context(), i, e)
	if err != nil {
		return err
	}
	n, size := binary.Uvarint(dir)
	if size <= 0 || n > uint64(len(dir)-size)/dirEntrySize || b.Rows == 0 || b.Rows > 1<<16 {
		return ErrCorrupt
	}
	entries := size + int(n)*dirEntrySize
	b.dir, b.stats = dir[size:entries], dir[entries:]
	b.slot = (binary.LittleEndian.Uint32(e[40:]) + uint32(size)) / dirEntrySize
	b.cols = grow(b.cols, int(n))
	b.parsed = grow(b.parsed, vec.BitmapWords(int(n)))
	clear(b.parsed)
	b.wordCols = b.wordCols[:0]
	b.sharedWordsOpen = false
	b.timesRead, b.depth = false, 0
	if b.d == nil {
		b.d = &b.ownD
	}
	if b.d.pageCachePart != nil && (b.d.pageCachePart != p || b.d.pageCacheBlk != i) {
		b.d.clearPageCache()
	}
	if space := b.anchorSpace(); space.owner == b {
		space.anchors = space.anchors[:0]
	}

	return nil
}

// dirKey orders directory entry i by path id, then kind.
func (b *Block) dirKey(i int) uint64 {
	e := b.dir[i*dirEntrySize:]

	return uint64(binary.LittleEndian.Uint32(e))<<8 | uint64(e[4])
}

// seek returns the first directory entry whose key is not below key.
func (b *Block) seek(key uint64) int {
	lo, hi := 0, len(b.cols)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if b.dirKey(mid) < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return lo
}

// readStats fills the statistics of c from those at offset at of stats,
// as the kind, encoding and flags of c call for, and returns their bytes; it
// marks c bad when they run short.
func readStats(stats []byte, at uint32, c *ColumnRef, hasIndexDirLen, groupWordIndex bool) int {
	r := reader{}
	if uint64(at) <= uint64(len(stats)) {
		r.buf = stats[at:]
	} else {
		r.bad = true
	}
	switch c.Kind {
	case vec.KindInt:
		c.MinInt, c.MaxInt = unzigzag(r.uvarint()), unzigzag(r.uvarint())
	case vec.KindFloat:
		c.MinFloat, c.MaxFloat = math.Float64frombits(r.uint64()), math.Float64frombits(r.uint64())
	case vec.KindNull, vec.KindBool, vec.KindString, vec.KindVariant:
	default:
		r.bad = true
	}
	if c.flags&flagSparse != 0 {
		switch {
		case c.flags&flagSharedPresence != 0:
			off, size := r.uvarint(), r.uvarint()
			if crc := r.bytes(4); crc != nil && size > 0 && off <= math.MaxUint32 && size <= math.MaxUint32 {
				c.presenceOff, c.presence, c.presenceCRC = uint32(off), uint32(size), binary.LittleEndian.Uint32(crc)
			} else {
				r.bad = true
			}
		case c.enc == encNone || c.enc == encConst:
			if c.length == 0 {
				r.bad = true
			} else {
				c.presenceOff, c.presence, c.presenceCRC = c.off, c.length, c.crc
			}
		default:
			size := r.uvarint()
			if crc := r.bytes(4); crc != nil && size > 0 && size <= uint64(c.length) {
				c.presenceOff, c.presence, c.presenceCRC = c.off, uint32(size), binary.LittleEndian.Uint32(crc)
			} else {
				r.bad = true
			}
		}
	} else if c.flags&flagSharedPresence != 0 {
		r.bad = true
	}
	if c.enc == encDict {
		head := r.uvarint()
		if crc := r.bytes(4); crc != nil && head > 0 && head <= uint64(c.length) {
			c.head, c.headCRC = uint32(head), binary.LittleEndian.Uint32(crc)
		} else {
			r.bad = true
		}
	}
	if c.flags&flagPaged != 0 {
		front := r.uvarint()
		if crc := r.bytes(4); crc != nil && front > 0 && front <= uint64(c.length) {
			c.front, c.frontCRC = uint32(front), binary.LittleEndian.Uint32(crc)
		} else {
			r.bad = true
		}
	}
	if c.flags&flagIndexed != 0 {
		if groupWordIndex {
			dirOffB := r.bytes(4)
			dirLen := r.uvarint()
			listsOffB := r.bytes(4)
			listsLen := r.uvarint()
			if dirOffB != nil && listsOffB != nil &&
				dirLen >= indexTrailer && dirLen <= math.MaxUint32 &&
				listsLen > 0 && listsLen <= math.MaxUint32 &&
				dirLen+listsLen <= math.MaxUint32 {
				c.wordDirOff = binary.LittleEndian.Uint32(dirOffB)
				c.indexDir = uint32(dirLen)
				c.wordListsOff = binary.LittleEndian.Uint32(listsOffB)
				c.wordListsLen = uint32(listsLen)
				c.index = c.indexDir + c.wordListsLen
			} else {
				r.bad = true
			}
		} else {
			index := r.uvarint()
			if index <= uint64(c.length) {
				c.index = uint32(index)
			} else {
				r.bad = true
			}
			if hasIndexDirLen {
				dir := r.uvarint()
				if dir >= indexTrailer && dir <= index {
					c.indexDir = uint32(dir)
					c.wordListsLen = uint32(index - dir)
				} else {
					r.bad = true
				}
			}
		}
	}
	if c.enc == encConst && c.Kind != vec.KindInt {
		c.constVal = r.bytes(r.uvarint())
	}
	if c.flags&flagStringBounds != 0 {
		if c.Kind != vec.KindString || c.enc == encConst {
			r.bad = true
		} else if sb := r.bytes(strBoundsSize); sb != nil {
			minPfx := binary.LittleEndian.Uint64(sb[0:8])
			maxPfx := binary.LittleEndian.Uint64(sb[8:16])
			meta := sb[16]
			minTag, maxTag, _, ok := unpackStrMeta(meta)
			if !ok || minPfx > maxPfx || (minPfx == maxPfx && minTag > maxTag) {
				r.bad = true
			} else {
				c.minStrPrefix = minPfx
				c.maxStrPrefix = maxPfx
				c.strMeta = meta
			}
		}
	}
	if c.extFlags&flagSingleToken != 0 {
		if c.Kind != vec.KindString || c.enc == encConst {
			r.bad = true
		} else if st := r.bytes(singleTokenMetaSize); st != nil {
			meta := binary.LittleEndian.Uint64(st)
			if _, _, _, ok := unpackSingleTokenMeta(meta); !ok {
				r.bad = true
			} else {
				c.singleTokenMeta = meta
			}
		}
	} else if c.extFlags&flagSingleTokenLower != 0 {
		r.bad = true
	}
	if c.extFlags&flagWordRows != 0 {
		if c.Kind != vec.KindString || c.enc != encFlat || c.flags&flagIndexed != 0 || c.extFlags&flagBlob != 0 {
			r.bad = true
		} else if wr := r.uvarint(); wr < wordRowsFooterSize || wr > uint64(c.length) {
			r.bad = true
		} else {
			c.wordRows = uint32(wr)
		}
	}
	if c.extFlags&flagBlob != 0 {
		if (c.Kind != vec.KindString && c.Kind != vec.KindVariant) ||
			c.enc != encFlat ||
			c.flags&(flagPaged|flagPageFilter|flagCounts) != 0 {
			r.bad = true
		}
	}
	if r.bad {
		c.bad = true

		return 0
	}

	return len(stats) - int(at) - len(r.buf)
}

// col returns column i, decoding its directory entry on first use.
func (b *Block) col(i int) *ColumnRef {
	c := &b.cols[i]
	if b.parsed.Get(i) {
		return c
	}
	b.parsed.Set(i)
	e := b.dir[i*dirEntrySize:]
	*c = ColumnRef{
		PathID:   binary.LittleEndian.Uint32(e),
		Kind:     vec.Kind(e[4]),
		Count:    int(binary.LittleEndian.Uint32(e[8:])),
		enc:      e[5],
		flags:    e[6],
		extFlags: e[7],
		off:      binary.LittleEndian.Uint32(e[12:]),
		length:   binary.LittleEndian.Uint32(e[16:]),
		crc:      binary.LittleEndian.Uint32(e[20:]),
		slot:     b.slot + uint32(i),
	}
	groupWI := b.part.hasGroupWordIndex()
	readStats(b.stats, binary.LittleEndian.Uint32(e[24:]), c, b.part.compatFlags&CompatIndexDirLen != 0, groupWI)
	indexOK := true
	if c.flags&flagIndexed != 0 {
		if groupWI {
			if (c.flags&flagPaged == 0 && c.extFlags&flagBlob == 0 && c.enc != encDict) || len(b.part.groups) == 0 {
				indexOK = false
			} else {
				g := &b.part.groups[b.part.groupOf(b.index)]
				indexOK = uint64(c.wordDirOff)+uint64(c.indexDir) <= g.wordDirsLen &&
					uint64(c.wordListsOff) <= g.wordListsLen &&
					uint64(c.wordListsLen) <= g.wordListsLen
			}
		} else {
			indexOK = c.splitIndex()
		}
	}
	if c.bad || c.Count <= 0 || c.Count > b.Rows || uint64(c.off)+uint64(c.length) > uint64(b.length) ||
		int(c.PathID) >= len(b.part.paths) || (c.flags&flagSparse == 0) != (c.Count == b.Rows) ||
		(c.flags&flagPageFilter != 0 && c.flags&flagPaged == 0) ||
		(c.flags&flagSharedPresence != 0 && uint64(c.presenceOff)+uint64(c.presence) > uint64(b.length)) ||
		(c.hasInlinePresence() &&
			(c.enc == encDict && c.presence > c.head || c.flags&flagPaged != 0 && c.presence > c.front ||
				c.extFlags&flagWordRows != 0 && uint64(c.presence)+uint64(c.wordRows) > uint64(c.length))) ||
		(c.extFlags&flagWordRows != 0 && c.flags&flagPaged != 0 && uint64(c.front)+uint64(c.wordRows) > uint64(c.length)) ||
		(c.extFlags&flagBlob != 0 && !b.part.HasBlobTier()) ||
		!indexOK {
		*c = ColumnRef{PathID: c.PathID, Kind: c.Kind, bad: true}
	}

	return c
}

// Index returns the number of the block in its part.
func (b *Block) Index() int { return b.index }

// Columns returns every column of the block, ordered by path id and kind.
func (b *Block) Columns() []ColumnRef {
	for i := range b.cols {
		b.col(i)
	}

	return b.cols
}

// Path returns the columns stored for a path, one per value kind.
func (b *Block) Path(pathID uint32) []ColumnRef {
	lo := b.seek(uint64(pathID) << 8)
	hi := lo
	for hi < len(b.cols) && b.dirKey(hi)>>8 == uint64(pathID) {
		b.col(hi)
		hi++
	}

	return b.cols[lo:hi]
}

// Column returns the column of a path that holds values of kind.
func (b *Block) Column(pathID uint32, kind vec.Kind) (*ColumnRef, bool) {
	key := uint64(pathID)<<8 | uint64(kind)
	i := b.seek(key)
	if i == len(b.cols) || b.dirKey(i) != key {
		return nil, false
	}

	return b.col(i), true
}

// MayContainToken reports whether any string of the block may contain the
// token with this hash, which is always true for a block written without a
// filter, and fails when the filter is damaged.
func (b *Block) MayContainToken(hash uint64) (bool, error) {
	if b.part.blocks != nil {
		return b.part.MayContainToken(b.index, hash)
	}
	fc := FilterCursor{p: b.part, ctx: b.context(), groupIdx: -1}
	defer fc.Close()

	return fc.MayContainToken(b.index, hash)
}

// MayContainTokenIn reports whether a string of the block's column with this
// path and kind may contain the token: the answer of the column's own filter,
// or of the one that the columns without a filter of their own share.
func (b *Block) MayContainTokenIn(pathID uint32, kind vec.Kind, hash uint64) (bool, error) {
	if b.part.blocks != nil {
		return b.part.MayContainTokenIn(b.index, pathID, kind, hash)
	}
	fc := FilterCursor{p: b.part, ctx: b.context(), groupIdx: -1}
	defer fc.Close()

	return fc.MayContainTokenIn(b.index, pathID, kind, hash)
}

// MayContainTokensIn reports whether the strings of the block's column with
// this path and kind may contain every token of hashes.
func (b *Block) MayContainTokensIn(pathID uint32, kind vec.Kind, hashes []uint64) (bool, error) {
	if b.part.blocks != nil {
		return b.part.MayContainTokensIn(b.index, pathID, kind, hashes)
	}
	fc := FilterCursor{p: b.part, ctx: b.context(), groupIdx: -1}
	defer fc.Close()

	return fc.MayContainTokensIn(b.index, pathID, kind, hashes)
}

// FilterProbe holds the hashes required of a string or variant column's token
// and n-gram filters, plus optional folded pattern words/prefix/exact-substring
// for O(1) single-token column skipping before probing filters.
type FilterProbe struct {
	Hashes   []uint64
	Prefixes []uint64
	Ngrams   []uint64
	Chars    []uint64
	Words    [][]byte
	Prefix   []byte
	ExactSub []byte
}

// Empty reports whether fp carries no filter hashes to test.
func (fp FilterProbe) Empty() bool {
	return len(fp.Hashes) == 0 && len(fp.Prefixes) == 0 && len(fp.Ngrams) == 0
}

// MayContainIn reports whether the strings of the block's column with this
// path and kind may contain every token of hashes and every prefix of prefixes.
func (b *Block) MayContainIn(pathID uint32, kind vec.Kind, hashes, prefixes []uint64) (bool, error) {
	return b.MayContainProbeIn(pathID, kind, FilterProbe{Hashes: hashes, Prefixes: prefixes})
}

// MayContainProbeIn reports whether the strings of the block's column with
// this path and kind may satisfy fp across token, prefix, and n-gram filters.
func (b *Block) MayContainProbeIn(pathID uint32, kind vec.Kind, fp FilterProbe) (bool, error) {
	if kind == vec.KindString && (len(fp.Words) > 0 || len(fp.Prefix) > 0 || len(fp.ExactSub) > 0) {
		if ref, ok := b.Column(pathID, kind); ok && ref.SingleToken() && !ref.MayHoldMatch(fp.Words, fp.Prefix, fp.ExactSub) {
			return false, nil
		}
	}
	if b.part.blocks != nil {
		return b.part.MayContainProbeIn(b.index, pathID, kind, fp)
	}
	fc := FilterCursor{p: b.part, ctx: b.context(), groupIdx: -1}
	defer fc.Close()

	return fc.MayContainProbeIn(b.index, pathID, kind, fp)
}

// MayContainProbesIn probes each entry in probes against (pathID, kind) of b in
// a single filter-entry lookup, writing per-probe results into out
// (len(out) == len(probes)).
func (b *Block) MayContainProbesIn(pathID uint32, kind vec.Kind, probes []FilterProbe, out []bool) error {
	if len(probes) == 0 {
		return nil
	}
	var stRef *ColumnRef
	if kind == vec.KindString {
		if ref, ok := b.Column(pathID, kind); ok && ref.SingleToken() {
			stRef = ref
		}
	}
	if b.part.blocks != nil {
		if err := b.part.MayContainProbesIn(b.index, pathID, kind, probes, out); err != nil {
			return err
		}
	} else {
		fc := FilterCursor{p: b.part, ctx: b.context(), groupIdx: -1}
		defer fc.Close()
		if err := fc.MayContainProbesIn(b.index, pathID, kind, probes, out); err != nil {
			return err
		}
	}
	if stRef != nil {
		for k := range probes {
			if out[k] && (len(probes[k].Words) > 0 || len(probes[k].Prefix) > 0 || len(probes[k].ExactSub) > 0) {
				if !stRef.MayHoldMatch(probes[k].Words, probes[k].Prefix, probes[k].ExactSub) {
					out[k] = false
				}
			}
		}
	}

	return nil
}

// NoWords reports whether the token filters leave out the strings of the
// path: free-text search does not look at it.
func (b *Block) NoWords(pathID uint32) bool { return b.part.NoWords(pathID) }

// FilterColumns calls fn with the path id and kind of every column of the
// block that has a token filter of its own.
func (b *Block) FilterColumns(fn func(pathID uint32, kind vec.Kind)) {
	b.part.FilterColumns(b.index, fn)
}

// OwnFilter reports whether the block's column with this path and kind has
// a token filter of its own, which the footer of the part tells.
func (b *Block) OwnFilter(pathID uint32, kind vec.Kind) bool {
	return b.part.OwnFilter(b.index, pathID, kind)
}

// ColumnsMayContain returns dst, resized to a bit for every column of the
// block in the order of Columns, with the bit set of each column whose
// strings may contain every token of hashes.
func (b *Block) ColumnsMayContain(dst vec.Bitmap, hashes []uint64) (vec.Bitmap, error) {
	return b.ColumnsMayContainWithPrefixes(dst, hashes, nil)
}

// ColumnsMayContainWithPrefixes returns dst, resized to a bit for every column
// of the block in the order of Columns, with the bit set of each column whose
// strings may contain every token of hashes and every prefix of prefixes.
func (b *Block) ColumnsMayContainWithPrefixes(dst vec.Bitmap, hashes, prefixes []uint64) (vec.Bitmap, error) {
	return b.ColumnsMayContainProbe(dst, FilterProbe{Hashes: hashes, Prefixes: prefixes})
}

// SearchProbe holds the result of Block.ProbeSearch for one FilterProbe,
// separating columns with an own token filter from the block's shared
// small-column space without parsing small-column directory entries.
type SearchProbe struct {
	Filtered   bool
	SharedMay  bool
	OwnRefs    []*ColumnRef
	OwnSkipped int
	OwnMask    vec.Bitmap
}

// ProbeSearch probes the open block's token filters for fp, populating dst
// with whether the shared small-column filter admitted fp and the ColumnRefs
// of own-filter columns that admitted fp (excluding paths in excluded or
// NoWords). Small-column directory entries are not parsed.
func (b *Block) ProbeSearch(dst *SearchProbe, fp FilterProbe, excluded vec.Bitmap) error {
	p := b.part
	dst.OwnRefs = dst.OwnRefs[:0]
	dst.OwnSkipped = 0
	dst.OwnMask = grow(dst.OwnMask, vec.BitmapWords(len(b.cols)))
	clear(dst.OwnMask)
	wantWords := len(fp.Hashes) > 0 || len(fp.Prefixes) > 0
	wantNgrams := p.hasNgrams && len(fp.Ngrams) > 0
	if len(p.groups) == 0 {
		dst.Filtered = false
		dst.SharedMay = true

		return nil
	}
	gi := p.groupOf(b.index)
	g, first, end := p.blockFilters(b.index)
	filtered := wantWords || wantNgrams
	dst.Filtered = filtered
	if !filtered {
		dst.SharedMay = true
		for f := first; f < end; f++ {
			e := p.filters[f*filterEntrySize:]
			if e[6]&filterNgram != 0 {
				continue
			}
			path := binary.LittleEndian.Uint32(e)
			if path == noPath {
				continue
			}
			kind := vec.Kind(e[4])
			key := uint64(path)<<8 | uint64(kind)
			i := b.seek(key)
			if i == len(b.cols) || b.dirKey(i) != key {
				continue
			}
			dst.OwnMask.Set(i)
			if (excluded != nil && excluded.Get(int(path))) || p.NoWords(path) {
				continue
			}
			ref := b.col(i)
			if ref.Count == 0 {
				continue
			}
			if kind == vec.KindString && ref.SingleToken() && !ref.MayHoldMatch(fp.Words, fp.Prefix, fp.ExactSub) {
				continue
			}
			dst.OwnRefs = append(dst.OwnRefs, ref)
		}

		return nil
	}
	var fc FilterCursor
	if p.blocks == nil {
		fc = FilterCursor{p: p, ctx: b.context(), groupIdx: -1}
		defer fc.Close()
	}
	if p.blocks != nil {
		if wantWords {
			p.aheadStripeFirst(gi, fp.Hashes, fp.Prefixes)
		} else {
			p.aheadStripeFirst(gi, fp.Ngrams, fp.Chars)
		}
	}
	dst.SharedMay = false
	for f := first; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 {
			continue
		}
		path := binary.LittleEndian.Uint32(e)
		kind := vec.Kind(e[4])
		if path == noPath {
			if kind != 0 {
				continue
			}
			may := true
			if wantWords {
				var err error
				if p.blocks != nil {
					may, err = p.holdsWithPrefixes(g, f, fp.Hashes, fp.Prefixes)
				} else {
					may, err = fc.holdsWithPrefixes(gi, g, f, fp.Hashes, fp.Prefixes)
				}
				if err != nil {
					return err
				}
			}
			if may && wantNgrams {
				if fn, _ := p.columnNgramFilter(first, end, noPath, 0); fn >= 0 {
					var err error
					if p.blocks != nil {
						may, err = p.holdsNgrams(g, fn, fp.Ngrams, fp.Chars)
					} else {
						may, err = fc.holdsNgrams(gi, g, fn, fp.Ngrams, fp.Chars)
					}
					if err != nil {
						return err
					}
				}
			}
			dst.SharedMay = may

			continue
		}
		key := uint64(path)<<8 | uint64(kind)
		i := b.seek(key)
		if i == len(b.cols) || b.dirKey(i) != key {
			continue
		}
		dst.OwnMask.Set(i)
		if (excluded != nil && excluded.Get(int(path))) || p.NoWords(path) {
			continue
		}
		ref := b.col(i)
		if ref.Count == 0 {
			continue
		}
		if kind == vec.KindString && ref.SingleToken() && !ref.MayHoldMatch(fp.Words, fp.Prefix, fp.ExactSub) {
			if !ref.Const() {
				dst.OwnSkipped++
			}

			continue
		}
		may := true
		if wantWords {
			var err error
			if p.blocks != nil {
				may, err = p.holdsWithPrefixes(g, f, fp.Hashes, fp.Prefixes)
			} else {
				may, err = fc.holdsWithPrefixes(gi, g, f, fp.Hashes, fp.Prefixes)
			}
			if err != nil {
				return err
			}
		}
		if may && wantNgrams {
			if fn, _ := p.columnNgramFilter(first, end, path, kind); fn >= 0 {
				var err error
				if p.blocks != nil {
					may, err = p.holdsNgrams(g, fn, fp.Ngrams, fp.Chars)
				} else {
					may, err = fc.holdsNgrams(gi, g, fn, fp.Ngrams, fp.Chars)
				}
				if err != nil {
					return err
				}
			}
		}
		if may {
			dst.OwnRefs = append(dst.OwnRefs, ref)
		} else if !ref.Const() {
			dst.OwnSkipped++
		}
	}

	return nil
}

// CountSmallStringColumns returns the number of non-constant, non-excluded,
// non-NoWords string and variant columns in b not marked in ownMask, scanning
// fixed directory entries without decoding column statistics.
func (b *Block) CountSmallStringColumns(ownMask, excluded vec.Bitmap) int {
	p := b.part
	n := len(b.cols)
	dir := b.dir
	count := 0
	for i := range n {
		if ownMask != nil && ownMask.Get(i) {
			continue
		}
		e := dir[i*dirEntrySize:]
		kind := vec.Kind(e[4])
		if kind != vec.KindString && kind != vec.KindVariant {
			continue
		}
		if e[5] == encConst || binary.LittleEndian.Uint32(e[8:]) == 0 {
			continue
		}
		pathID := binary.LittleEndian.Uint32(e)
		if p.NoWords(pathID) || (excluded != nil && excluded.Get(int(pathID))) {
			continue
		}
		count++
	}

	return count
}

// HasSmallStringColumn reports whether b holds at least one non-excluded,
// non-NoWords string or variant column not marked in ownMask.
func (b *Block) HasSmallStringColumn(ownMask, excluded vec.Bitmap) bool {
	p := b.part
	n := len(b.cols)
	dir := b.dir
	for i := range n {
		if ownMask != nil && ownMask.Get(i) {
			continue
		}
		e := dir[i*dirEntrySize:]
		kind := vec.Kind(e[4])
		if kind != vec.KindString && kind != vec.KindVariant {
			continue
		}
		if binary.LittleEndian.Uint32(e[8:]) == 0 {
			continue
		}
		pathID := binary.LittleEndian.Uint32(e)
		if p.NoWords(pathID) || (excluded != nil && excluded.Get(int(pathID))) {
			continue
		}

		return true
	}

	return false
}

// AnySmallExcluded reports whether any pathID in excludedIDs exists in b as a
// non-NoWords string or variant column not marked in ownMask.
func (b *Block) AnySmallExcluded(ownMask vec.Bitmap, excludedIDs []uint32) bool {
	for _, pid := range excludedIDs {
		if b.part.NoWords(pid) {
			continue
		}
		for _, kind := range [2]vec.Kind{vec.KindString, vec.KindVariant} {
			key := uint64(pid)<<8 | uint64(kind)
			i := b.seek(key)
			if i == len(b.cols) || b.dirKey(i) != key {
				continue
			}
			if ownMask != nil && ownMask.Get(i) {
				continue
			}
			if binary.LittleEndian.Uint32(b.dir[i*dirEntrySize+8:]) > 0 {
				return true
			}
		}
	}

	return false
}

// ColumnsMayContainProbe returns dst, resized to a bit for every column of the
// block in the order of Columns, with the bit set of each column whose strings
// may satisfy fp across token, prefix, and n-gram filters.
func (b *Block) ColumnsMayContainProbe(dst vec.Bitmap, fp FilterProbe) (vec.Bitmap, error) {
	p := b.part
	dst = grow(dst, vec.BitmapWords(len(b.cols)))
	clear(dst)
	wantWords := len(fp.Hashes) > 0 || len(fp.Prefixes) > 0
	wantNgrams := p.hasNgrams && len(fp.Ngrams) > 0
	if len(p.groups) == 0 || (!wantWords && !wantNgrams) {
		dst.SetAll(len(b.cols))

		return dst, nil
	}
	gi := p.groupOf(b.index)
	g, first, end := p.blockFilters(b.index)
	var fc FilterCursor
	if p.blocks == nil {
		fc = FilterCursor{p: p, ctx: b.context(), groupIdx: -1}
		defer fc.Close()
	}
	if p.blocks != nil {
		if wantWords {
			p.aheadStripeFirst(gi, fp.Hashes, fp.Prefixes)
		} else {
			p.aheadStripeFirst(gi, fp.Ngrams, fp.Chars)
		}
	}
	for f := first; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 || binary.LittleEndian.Uint32(e) != noPath || vec.Kind(e[4]) != 0 {
			continue
		}
		may := true
		if wantWords {
			var err error
			if p.blocks != nil {
				may, err = p.holdsWithPrefixes(g, f, fp.Hashes, fp.Prefixes)
			} else {
				may, err = fc.holdsWithPrefixes(gi, g, f, fp.Hashes, fp.Prefixes)
			}
			if err != nil {
				return dst, err
			}
		}
		if may && wantNgrams {
			if fn, _ := p.columnNgramFilter(first, end, noPath, 0); fn >= 0 {
				var err error
				if p.blocks != nil {
					may, err = p.holdsNgrams(g, fn, fp.Ngrams, fp.Chars)
				} else {
					may, err = fc.holdsNgrams(gi, g, fn, fp.Ngrams, fp.Chars)
				}
				if err != nil {
					return dst, err
				}
			}
		}
		if may {
			dst.SetAll(len(b.cols))
		}
	}
	for f := first; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 {
			continue
		}
		path := binary.LittleEndian.Uint32(e)
		if path == noPath {
			continue
		}
		kind := vec.Kind(e[4])
		key := uint64(path)<<8 | uint64(kind)
		i := b.seek(key)
		if i == len(b.cols) || b.dirKey(i) != key {
			continue
		}
		if ref := b.col(i); ref.SingleToken() && !ref.MayHoldMatch(fp.Words, fp.Prefix, fp.ExactSub) {
			dst[i>>6] &^= 1 << (uint(i) & 63)

			continue
		}
		may := true
		if wantWords {
			var err error
			if p.blocks != nil {
				may, err = p.holdsWithPrefixes(g, f, fp.Hashes, fp.Prefixes)
			} else {
				may, err = fc.holdsWithPrefixes(gi, g, f, fp.Hashes, fp.Prefixes)
			}
			if err != nil {
				return dst, err
			}
		}
		if may && wantNgrams {
			if fn, _ := p.columnNgramFilter(first, end, path, kind); fn >= 0 {
				var err error
				if p.blocks != nil {
					may, err = p.holdsNgrams(g, fn, fp.Ngrams, fp.Chars)
				} else {
					may, err = fc.holdsNgrams(gi, g, fn, fp.Ngrams, fp.Chars)
				}
				if err != nil {
					return dst, err
				}
			}
		}
		if may {
			dst.Set(i)
		} else {
			dst[i>>6] &^= 1 << (uint(i) & 63)
		}
	}

	return dst, nil
}

// MayContainTokenIn is Block.MayContainTokenIn for block i, without opening
// it.
func (p *Part) MayContainTokenIn(i int, pathID uint32, kind vec.Kind, hash uint64) (bool, error) {
	hashes := [1]uint64{hash}

	return p.MayContainTokensIn(i, pathID, kind, hashes[:])
}

// MayContainTokensIn is Block.MayContainTokensIn for block i, without
// opening it.
func (p *Part) MayContainTokensIn(i int, pathID uint32, kind vec.Kind, hashes []uint64) (bool, error) {
	return p.MayContainIn(i, pathID, kind, hashes, nil)
}

// MayContainIn is Block.MayContainIn for block i, without opening it.
func (p *Part) MayContainIn(i int, pathID uint32, kind vec.Kind, hashes, prefixes []uint64) (bool, error) {
	return p.MayContainProbeIn(i, pathID, kind, FilterProbe{Hashes: hashes, Prefixes: prefixes})
}

// MayContainProbeIn is Block.MayContainProbeIn for block i, without opening it.
func (p *Part) MayContainProbeIn(i int, pathID uint32, kind vec.Kind, fp FilterProbe) (bool, error) {
	if len(p.groups) == 0 || p.NoWords(pathID) {
		return true, nil
	}
	g, first, end := p.blockFilters(i)
	f, _ := p.columnFilter(first, end, pathID, kind)
	if f < 0 {
		return false, nil
	}
	wantWords := len(fp.Hashes) > 0 || (len(fp.Prefixes) > 0 && p.filters[f*filterEntrySize+6]&filterPrefix4 != 0)
	if wantWords {
		if p.readAhead != nil {
			if h, ok := firstHash(fp.Hashes, fp.Prefixes); ok {
				p.aheadColumn(p.groupOf(i), pathID, kind, h)
			}
		}
		may, err := p.holdsWithPrefixes(g, f, fp.Hashes, fp.Prefixes)
		if !may || err != nil {
			return may, err
		}
	}
	if p.hasNgrams && len(fp.Ngrams) > 0 {
		fn, _ := p.columnNgramFilter(first, end, pathID, kind)
		if fn < 0 {
			return false, nil
		}
		if p.readAhead != nil {
			if p.filters[fn*filterEntrySize+6]&filterCharsOnly != 0 {
				if len(fp.Chars) > 0 {
					p.aheadColumnFilter(p.groupOf(i), pathID, kind, true, fp.Chars[0])
				}
			} else {
				p.aheadColumnFilter(p.groupOf(i), pathID, kind, true, fp.Ngrams[0])
			}
		}

		return p.holdsNgrams(g, fn, fp.Ngrams, fp.Chars)
	}

	return true, nil
}

// MayContainProbesIn probes each entry in probes against (pathID, kind) of
// block i in a single filter-entry lookup, writing per-probe results into out
// (len(out) == len(probes)).
func (p *Part) MayContainProbesIn(i int, pathID uint32, kind vec.Kind, probes []FilterProbe, out []bool) error {
	if len(probes) == 0 {
		return nil
	}
	if len(p.groups) == 0 || p.NoWords(pathID) {
		for k := range probes {
			out[k] = true
		}

		return nil
	}
	if p.blocks == nil {
		fc := FilterCursor{p: p, groupIdx: -1}
		defer fc.Close()

		return fc.MayContainProbesIn(i, pathID, kind, probes, out)
	}
	g, first, end := p.blockFilters(i)
	f, _ := p.columnFilter(first, end, pathID, kind)
	if f < 0 {
		clear(out[:len(probes)])

		return nil
	}
	gi := p.groupOf(i)
	e := p.filters[f*filterEntrySize:]
	hasPrefix4 := e[6]&filterPrefix4 != 0
	pieces, before := uint64(binary.LittleEndian.Uint32(e[8:])), uint64(binary.LittleEndian.Uint32(e[12:]))
	cells := p.filterCells(f)
	stripes := int(g.stripes)
	perStripe := uint64(cells) / g.stripes
	size := pieces / perStripe
	fn := -2 // unresolved ngram filter index
	for k := range probes {
		fp := &probes[k]
		may := true
		wantWords := len(fp.Hashes) > 0 || (len(fp.Prefixes) > 0 && hasPrefix4)
		if wantWords {
			if p.readAhead != nil {
				if h, ok := firstHash(fp.Hashes, fp.Prefixes); ok {
					p.aheadColumn(gi, pathID, kind, h)
				}
			}
			var err error
			if len(fp.Hashes) > 0 {
				may, err = p.holdsFilterHashes(g, before, cells, stripes, perStripe, size, fp.Hashes)
				if err != nil {
					return err
				}
			}
			if may && hasPrefix4 && len(fp.Prefixes) > 0 {
				may, err = p.holdsFilterHashes(g, before, cells, stripes, perStripe, size, fp.Prefixes)
				if err != nil {
					return err
				}
			}
		}
		if may && p.hasNgrams && len(fp.Ngrams) > 0 {
			if fn == -2 {
				fn, _ = p.columnNgramFilter(first, end, pathID, kind)
			}
			if fn < 0 {
				may = false
			} else {
				if p.readAhead != nil {
					if p.filters[fn*filterEntrySize+6]&filterCharsOnly != 0 {
						if len(fp.Chars) > 0 {
							p.aheadColumnFilter(gi, pathID, kind, true, fp.Chars[0])
						}
					} else {
						p.aheadColumnFilter(gi, pathID, kind, true, fp.Ngrams[0])
					}
				}
				var err error
				may, err = p.holdsNgrams(g, fn, fp.Ngrams, fp.Chars)
				if err != nil {
					return err
				}
			}
		}
		out[k] = may
	}

	return nil
}

func (p *Part) holdsFilterHashes(g *filterGroup, before uint64, cells, stripes int, perStripe, size uint64, hashes []uint64) (bool, error) {
	for _, h := range hashes {
		stripe := uint64(tokenfilter.Block(h, stripes))
		cell := uint64(tokenfilter.Block(h, cells))
		n := stripe*g.stripe + before + (cell-stripe*perStripe)*size
		pg := n / pageBlocks
		at := n - pg*pageBlocks
		var may bool
		if at+size <= pageBlocks {
			if g.sound[pg>>6].Load()>>(pg&63)&1 == 0 {
				if err := p.checkPages(g, n, size); err != nil {
					return false, err
				}
			}
			from := g.off + pg*filterPage + (1+at)*tokenfilter.BlockBytes
			may = tokenfilter.CellMayContain(p.blocks[from:from+size*tokenfilter.BlockBytes], h, cells)
		} else {
			if err := p.checkPages(g, n, size); err != nil {
				return false, err
			}
			may = p.splitCellMayContain(g, n, size, h, cells)
		}
		if !may {
			return false, nil
		}
	}

	return true, nil
}

// MayContainAnyTokenIn reports whether the strings of block i's column with
// this path and kind may contain at least one token of hashes.
func (p *Part) MayContainAnyTokenIn(i int, pathID uint32, kind vec.Kind, hashes []uint64) (bool, error) {
	if len(hashes) == 0 {
		return true, nil
	}
	if len(p.groups) == 0 || p.NoWords(pathID) {
		return true, nil
	}
	g, first, end := p.blockFilters(i)
	f, _ := p.columnFilter(first, end, pathID, kind)
	if f < 0 {
		return false, nil
	}
	if p.readAhead != nil {
		p.aheadColumnHashes(p.groupOf(i), pathID, kind, hashes)
	}

	return p.holdsAny(g, f, hashes)
}

// ForgetReadAhead makes the lookups in the token filters ask for their
// pages again, and every read check what it reads again, after the pages
// of the part were let go of.
func (p *Part) ForgetReadAhead() {
	if p.recent != nil {
		p.recent.advised.Store(false)
	}
	if d := p.timeSlices.Load(); d != nil {
		for i := range d.advised {
			d.advised[i].Store(0)
		}
	}
	for i := range p.groups {
		for j := range p.groups[i].advised {
			p.groups[i].advised[j].Store(0)
		}
		for j := range p.groups[i].wordDirsAdvised {
			p.groups[i].wordDirsAdvised[j].Store(0)
		}
		for j := range p.groups[i].wordListsAdvised {
			p.groups[i].wordListsAdvised[j].Store(0)
		}
	}
	for i := range p.dirAdvised {
		p.dirAdvised[i].Store(0)
	}
	p.dirOpens.Store(0)
	for i := range p.advised {
		p.advised[i].Store(0)
		p.advisedHead[i].Store(0)
		p.advisedIndex[i].Store(0)
		p.advisedIndexDir[i].Store(0)
		p.advisedCodes[i].Store(0)
		p.advisedFront[i].Store(0)
		p.advisedPresence[i].Store(0)
	}
	for i := range p.advisedPages {
		p.advisedPages[i].Store(0)
	}
	for i := range p.advisedListSecs {
		p.advisedListSecs[i].Store(0)
	}
	for _, d := range p.dicts {
		if d != nil {
			d.asked.Store(false)
			d.metaAdvised.Store(false)
			for i := range d.wanted {
				d.wanted[i].Store(0)
			}
		}
	}
	p.Recheck()
}

// Recheck makes every read of the part check what it reads against its
// checksum again. A column and a page of a token filter are checked when
// they are first read and not again until then: the bytes of a part do not
// change, and what a device returns for them later is checked by calling
// this from time to time.
func (p *Part) Recheck() {
	if p.zdicts != nil {
		p.zdicts.recheck.Store(true)
	}
	if p.recent != nil {
		if small := p.recent.part.Load(); small != nil {
			small.Recheck()
		}
	}
	if d := p.timeSlices.Load(); d != nil {
		for i := range d.sound {
			d.sound[i].Store(0)
		}
	}
	for i := range p.sound {
		p.sound[i].Store(0)
		p.soundHead[i].Store(0)
		p.soundFront[i].Store(0)
		p.soundCodes[i].Store(0)
		p.soundPresence[i].Store(0)
	}
	for i := range p.soundIndex {
		p.soundIndex[i].Store(0)
		p.soundLists[i].Store(0)
	}
	for i := range p.soundPages {
		p.soundPages[i].Store(0)
	}
	for i := range p.soundBM25 {
		p.soundBM25[i].Store(0)
	}
	for i := range p.soundListSecs {
		p.soundListSecs[i].Store(0)
	}
	if bs := p.blob; bs != nil {
		for i := range bs.sound {
			if sb := bs.sound[i].Load(); sb != nil {
				for j := range sb.words {
					sb.words[j].Store(0)
				}
			}
		}
	}
	for i := range p.groups {
		for j := range p.groups[i].sound {
			p.groups[i].sound[j].Store(0)
		}
	}
	for _, d := range p.dicts {
		if d != nil {
			d.recheck()
		}
	}
}

// checked reports whether the bytes of a column match their checksum,
// which it takes when they were not seen to since the last Recheck.
func (b *Block) checked(ref *ColumnRef, chunk []byte) bool {
	word, bit := &b.part.sound[ref.slot>>6], uint64(1)<<(ref.slot&63)
	if word.Load()&bit != 0 {
		return true
	}
	b.ahead(ref)
	if ref.head > 0 && !b.checkedHead(ref, chunk) {
		return false
	}
	if b.part.soundCodes[ref.slot>>6].Load()&bit == 0 && crc32.Checksum(chunk[ref.head:], castagnoli) != ref.crc {
		return false
	}
	word.Or(bit)

	return true
}

// checkedHead reports whether the dictionary at the start of the chunk of a
// dictionary column matches its checksum, which it takes when it was not
// seen to since the last Recheck, asking for those bytes alone ahead.
func (b *Block) checkedHead(ref *ColumnRef, chunk []byte) bool {
	p := b.part
	word, bit := &p.soundHead[ref.slot>>6], uint64(1)<<(ref.slot&63)
	if word.Load()&bit != 0 {
		return true
	}
	if !b.noAhead && p.readAhead != nil && int64(ref.head) >= p.minReadSize() && p.advised[ref.slot>>6].Load()&bit == 0 {
		if asked := &p.advisedHead[ref.slot>>6]; asked.Load()&bit == 0 {
			asked.Or(bit)
			p.readAhead(b.start+int(ref.off), int(ref.head))
		}
	}
	if crc32.Checksum(chunk[:ref.head], castagnoli) != ref.headCRC {
		return false
	}
	word.Or(bit)

	return true
}

// ahead asks for the bytes of a column ahead of reading them, once until
// the pages of the part are let go of.
func (b *Block) ahead(ref *ColumnRef) {
	p := b.part
	if b.noAhead || p.readAhead == nil || int64(ref.length) < p.minReadSize() {
		return
	}
	word, bit := &p.advised[ref.slot>>6], uint64(1)<<(ref.slot&63)
	if word.Load()&bit != 0 {
		return
	}
	word.Or(bit)
	p.readAhead(b.start+int(ref.off), int(ref.length))
}

// aheadGap is the most bytes between two chunks that one request reads
// through rather than asking for the two apart: a device that serves a few
// thousand requests a second reads about this much in the time of one.
const aheadGap = 32 << 10

// Use is what a query reads of a column, which Ahead asks for.
type Use uint8

const (
	// UseValues reads the values of the column.
	UseValues Use = iota
	// UseLists reads the lists of the words of an indexed string column,
	// with the codes of a dictionary that map its entries to rows, and the
	// values of a string column without an index.
	UseLists
	// UseCounts reads the numbers of rows of the words of an indexed
	// string column, which its directory holds, and the values of a string
	// column without an index.
	UseCounts
	// UseBoth reads the values and the lists of the words.
	UseBoth
	// UsePresence reads only which rows hold a value of the column, and
	// nothing when every row holds one.
	UsePresence
	// UseLengths reads only the byte lengths (and presence) of a string column
	// without reading its paged text, falling back to full values for other
	// kinds or encodings.
	UseLengths
	// UseWordRows reads the lists of the words of an indexed string column
	// (like UseLists), or only the sampled word-rows suffix of an unindexed
	// flat string column that carries one, and full values otherwise.
	UseWordRows
)

// Want names the columns at a path id and what a query reads of them.
type Want struct {
	ID  uint32
	Use Use
}

// Ahead asks for what wants reads of the columns at their path ids that
// was not asked for yet, in one request for each run of ranges that lie
// less than CoalesceGap apart, whatever their size. The fast path stays
// inlineable so warm in-memory scans pay no function call when read-ahead is
// disabled.
func (b *Block) Ahead(wants []Want) {
	if b.part.readAhead == nil && (b.data != nil || b.part.source == nil) {
		return
	}
	b.aheadWants(wants)
}

func (b *Block) aheadWants(wants []Want) {
	b.collectWantSpans(wants)
	b.advise(b.spans)
}

// AppendLocalAheadSpans appends to dst the part-absolute byte ranges that wants
// newly advises in b on a local part, without issuing per-block readAhead calls
// so callers can coalesce spans across multiple blocks.
func (b *Block) AppendLocalAheadSpans(dst [][2]uint64, wants []Want) [][2]uint64 {
	if b.noAhead || b.data == nil || b.part == nil || b.part.readAhead == nil || len(wants) == 0 {
		return dst
	}
	b.collectWantSpans(wants)
	base := uint64(b.start)
	for _, s := range b.spans {
		if s[1] > s[0] {
			dst = append(dst, [2]uint64{base + uint64(s[0]), base + uint64(s[1])})
		}
	}

	return dst
}

// LocalWantsMaxBytes returns the upper-bound total byte length of the columns
// matched by wants in b from the in-memory block directory.
func (b *Block) LocalWantsMaxBytes(wants []Want) uint64 {
	if b.data == nil || b.part == nil || len(wants) == 0 {
		return 0
	}
	var total uint64
	for _, want := range wants {
		for i := b.seek(uint64(want.ID) << 8); i < len(b.cols) && b.dirKey(i)>>8 == uint64(want.ID); i++ {
			ref := b.col(i)
			if ref.bad {
				continue
			}
			total += uint64(ref.length) + uint64(ref.presence)
		}
	}

	return total
}

// SplitAndCoalesceBlockSpans partitions spans[from:] in-place into group-level
// spans outside b's payload (spans[from:filterEnd]) followed by b's own column
// spans coalesced across max(p.coalesceGap(), minGap) (spans[filterEnd:outEnd]),
// without bridging across [noBridgeLo, noBridgeHi) when noBridgeHi > noBridgeLo.
func (b *Block) SplitAndCoalesceBlockSpans(spans [][2]uint64, from int, minGap, noBridgeLo, noBridgeHi uint64) (filterEnd, outEnd int) {
	if b.part == nil || from < 0 || from >= len(spans) {
		return len(spans), len(spans)
	}
	blkStart := uint64(b.start)
	blkEnd := blkStart + uint64(b.length)
	split := from
	for i := from; i < len(spans); i++ {
		if spans[i][0] < blkStart || spans[i][1] > blkEnd {
			spans[split], spans[i] = spans[i], spans[split]
			split++
		}
	}
	intra := spans[split:]
	if len(intra) < 2 {
		return split, len(spans)
	}
	slices.SortFunc(intra, func(x, y [2]uint64) int { return cmp.Compare(x[0], y[0]) })
	gap := max(uint64(b.part.coalesceGap()), minGap)
	hasBarrier := noBridgeHi > noBridgeLo
	out := split
	for i := 0; i < len(intra); {
		lo, hi := intra[i][0], intra[i][1]
		for i++; i < len(intra) && intra[i][0] <= hi+gap; i++ {
			if hasBarrier && hi <= noBridgeLo && intra[i][0] >= noBridgeHi {
				break
			}
			hi = max(hi, intra[i][1])
		}
		spans[out] = [2]uint64{lo, hi}
		out++
	}

	return split, out
}

// BlockNoBridgeSpan returns the part-absolute text-pages range of ref inside b
// so intra-block coalescing does not bridge over uninspected pages.
func (b *Block) BlockNoBridgeSpan(ref *ColumnRef) (lo, hi uint64) {
	if ref == nil || ref.bad || ref.front >= ref.length {
		return 0, 0
	}
	const tableProbe = 4096
	endPages := ref.length
	if ref.enc == encDict && ref.head > ref.front && ref.head < ref.length {
		endPages = ref.head
	}
	startPages := min(endPages, ref.front+tableProbe)
	if startPages >= endPages {
		return 0, 0
	}
	base := uint64(b.start)

	return base + uint64(ref.off) + uint64(startPages), base + uint64(ref.off) + uint64(endPages)
}

// WantsNeedLocalReadAhead reports whether any column matched by wants in b still
// has unadvised bytes on a local part with read-ahead configured.
func (b *Block) WantsNeedLocalReadAhead(wants []Want) bool {
	p := b.part
	if b.noAhead || b.data == nil || p == nil || p.readAhead == nil {
		return false
	}
	for _, want := range wants {
		for i := b.seek(uint64(want.ID) << 8); i < len(b.cols) && b.dirKey(i)>>8 == uint64(want.ID); i++ {
			ref := b.col(i)
			if ref.bad || ((want.Use == UseLists || want.Use == UseCounts || want.Use == UseWordRows) && ref.Kind != vec.KindString) {
				continue
			}
			wordIdx, bit := ref.slot>>6, uint64(1)<<(ref.slot&63)
			if p.advised[wordIdx].Load()&bit != 0 {
				continue
			}
			if ref.enc == encDict && ref.head > 0 && p.advisedHead[wordIdx].Load()&bit != 0 &&
				(ref.head >= ref.length || p.advisedCodes[wordIdx].Load()&bit != 0) {
				continue
			}
			if want.Use == UsePresence {
				if ref.flags&flagSparse != 0 && p.advisedPresence[wordIdx].Load()&bit == 0 {
					return true
				}

				continue
			}
			if ref.length == 0 {
				continue
			}
			if ref.index > 0 && want.Use != UseValues && want.Use != UsePresence && want.Use != UseLengths {
				if p.hasGroupWordIndex() {
					g := &p.groups[p.groupOf(b.index)]
					if ci, col := g.findWordCol(ref.PathID, ref.Kind); col != nil {
						gBit := uint64(1) << (uint(ci) & 63)
						if g.wordDirsAdvised[ci>>6].Load()&gBit == 0 {
							return true
						}
						if want.Use != UseCounts && g.wordListsAdvised[ci>>6].Load()&gBit == 0 {
							if ref.wordListsLen <= aheadFullIndexListsMax {
								return true
							}
							if p.advisedListSecs == nil || p.advisedListSecs[ref.slot].Load()&listSecsInspectedBit == 0 {
								return true
							}
						}
					}
				} else if p.advisedIndex[wordIdx].Load()&bit == 0 && p.advisedIndexDir[wordIdx].Load()&bit == 0 {
					return true
				}
				if (want.Use == UseLists || want.Use == UseWordRows) && ref.enc == encDict && ref.head < ref.length && p.advisedCodes[wordIdx].Load()&bit == 0 {
					return true
				}
				if want.Use != UseBoth {
					continue
				}
			}
			if ref.index == 0 && want.Use == UseWordRows && ref.extFlags&flagWordRows != 0 {
				if p.advisedIndex[wordIdx].Load()&bit == 0 {
					return true
				}

				continue
			}
			if ref.index == 0 && (want.Use == UseLists || want.Use == UseCounts || want.Use == UseWordRows) && ref.flags&flagPageFilter != 0 {
				if p.advisedFront[wordIdx].Load()&bit == 0 {
					return true
				}

				continue
			}

			return true
		}
	}

	return false
}

// HasLocalFilterAdvice reports whether any column matched by wants in b already
// received read-ahead advice or cold-batch inspection for posting lists,
// filtered text pages, or chunks.
func (b *Block) HasLocalFilterAdvice(wants []Want) bool {
	p := b.part
	if b.data == nil || p == nil {
		return false
	}
	for _, want := range wants {
		for i := b.seek(uint64(want.ID) << 8); i < len(b.cols) && b.dirKey(i)>>8 == uint64(want.ID); i++ {
			ref := b.col(i)
			if ref.bad {
				continue
			}
			wordIdx, bit := ref.slot>>6, uint64(1)<<(ref.slot&63)
			if p.advised[wordIdx].Load()&bit != 0 || p.advisedCodes[wordIdx].Load()&bit != 0 ||
				p.advisedFront[wordIdx].Load()&bit != 0 || p.advisedHead[wordIdx].Load()&bit != 0 {
				return true
			}
			if ref.index > 0 {
				if p.hasGroupWordIndex() {
					g := &p.groups[p.groupOf(b.index)]
					if ci, col := g.findWordCol(ref.PathID, ref.Kind); col != nil {
						gBit := uint64(1) << (uint(ci) & 63)
						if g.wordListsAdvised[ci>>6].Load()&gBit != 0 || (want.Use == UseCounts && g.wordDirsAdvised[ci>>6].Load()&gBit != 0) {
							return true
						}
					}
					if p.advisedListSecs != nil && p.advisedListSecs[ref.slot].Load() != 0 {
						return true
					}
				} else if p.advisedIndex[wordIdx].Load()&bit != 0 || (want.Use == UseCounts && p.advisedIndexDir[wordIdx].Load()&bit != 0) {
					return true
				}
			} else if ref.extFlags&flagWordRows != 0 && p.advisedIndex[wordIdx].Load()&bit != 0 {
				return true
			} else if ref.flags&flagPageFilter != 0 && p.advisedPages != nil && p.advisedPages[ref.slot].Load() != 0 {
				return true
			}
		}
	}

	return false
}

func (b *Block) collectWantSpans(wants []Want) {
	p := b.part
	remote := b.data == nil && p.source != nil
	b.spans = b.spans[:0]
	for _, want := range wants {
		for i := b.seek(uint64(want.ID) << 8); i < len(b.cols) && b.dirKey(i)>>8 == uint64(want.ID); i++ {
			ref := b.col(i)
			if ref.bad || ((want.Use == UseLists || want.Use == UseCounts || want.Use == UseWordRows) && ref.Kind != vec.KindString) {
				continue
			}
			if want.Use == UsePresence {
				if ref.flags&flagSparse == 0 {
					continue
				}
				b.spans = b.presenceSpans(b.spans, ref)

				continue
			}
			if want.Use == UseLengths && ref.Kind == vec.KindString {
				switch ref.enc {
				case encConst:
					if ref.flags&flagSparse == 0 {
						continue
					}
					b.spans = b.presenceSpans(b.spans, ref)

					continue
				case encFlat:
					if ref.flags&flagPaged != 0 {
						if ref.flags&flagSharedPresence != 0 {
							b.spans = b.presenceSpans(b.spans, ref)
						}
						b.spans = b.frontSpans(b.spans, ref)

						continue
					}
				case encDict:
					if ref.flags&flagPaged != 0 {
						if ref.flags&flagSharedPresence != 0 {
							b.spans = b.presenceSpans(b.spans, ref)
						}
						b.spans = b.frontSpans(b.spans, ref)
						b.spans = b.codesSpans(b.spans, ref)

						continue
					}
				case encShared:
					if d, ok := p.Dictionary(ref.PathID); ok && !d.Odd() {
						if ref.flags&flagSparse == 0 {
							continue
						}
						b.spans = b.presenceSpans(b.spans, ref)

						continue
					}
				}
			}
			if ref.length == 0 {
				continue
			}
			if ref.index > 0 && want.Use != UseValues && want.Use != UsePresence && want.Use != UseLengths {
				if p.hasGroupWordIndex() {
					b.aheadGroupWordDirs(ref)
					if want.Use != UseCounts && ref.wordListsLen <= aheadFullIndexListsMax {
						b.aheadGroupWordLists(ref)
					}
				} else if want.Use == UseCounts {
					b.spans = b.indexDirSpans(b.spans, ref)
				} else {
					b.spans = b.indexReadSpans(b.spans, ref)
				}
				if want.Use == UseLists || want.Use == UseWordRows {
					b.spans = b.codesSpans(b.spans, ref)
				}
				if want.Use != UseBoth {
					continue
				}
			}
			if ref.index == 0 && want.Use == UseWordRows && ref.extFlags&flagWordRows != 0 {
				b.spans = b.wordRowsSpans(b.spans, ref)

				continue
			}
			if ref.index == 0 && want.Use == UseCounts && ref.Counted() {
				b.spans = b.headSpans(b.spans, ref)

				continue
			}
			if ref.index == 0 && (want.Use == UseLists || want.Use == UseCounts || want.Use == UseWordRows) && ref.flags&flagPageFilter != 0 {
				if ref.flags&flagSharedPresence != 0 {
					b.spans = b.presenceSpans(b.spans, ref)
				}
				b.spans = b.pageFilterFrontSpans(b.spans, ref)

				continue
			}
			if !remote {
				word, bit := &p.advised[ref.slot>>6], uint64(1)<<(ref.slot&63)
				if word.Load()&bit != 0 {
					continue
				}
				word.Or(bit)
			}
			b.spans = append(b.spans, [2]uint32{ref.off, ref.off + ref.length})
		}
	}
}

// columnSpan returns the [from, to) filter-block span of (pathID, kind) inside
// group g, populating g's span cache on first lookup.
func (p *Part) columnSpan(g *filterGroup, key uint64, pathID uint32, kind vec.Kind, ngram bool) (from, to uint64) {
	var known bool
	from, to, known = g.span(key)
	if known {
		return from, to
	}
	from, to = math.MaxUint32, 0
	for b := int(g.first); b < int(g.first+g.blocks); b++ {
		_, first, end := p.blockFilters(b)
		var f int
		switch {
		case ngram:
			f, _ = p.columnNgramFilter(first, end, pathID, kind)
		case pathID == noPath && kind == vec.KindInt:
			f = p.numberFilter(first, end)
		default:
			f, _ = p.columnFilter(first, end, pathID, kind)
		}
		if f >= 0 {
			e := p.filters[f*filterEntrySize:]
			pieces, before := uint64(binary.LittleEndian.Uint32(e[8:])), uint64(binary.LittleEndian.Uint32(e[12:]))
			from, to = min(from, before), max(to, before+pieces)
		}
	}
	from = min(from, to)
	g.keepSpan(key, from, to)

	return from, to
}

// aheadColumn asks for the pages that lookups of hash in the filters of one
// column read in group gi and in the groups after it. The pieces of the
// column's filters lie side by side in a stripe, block after block.
func (p *Part) aheadColumn(gi int, pathID uint32, kind vec.Kind, hash uint64) {
	p.aheadColumnFilter(gi, pathID, kind, false, hash)
}

func (p *Part) aheadColumnFilter(gi int, pathID uint32, kind vec.Kind, ngram bool, hash uint64) {
	key := uint64(pathID)<<9 | uint64(kind)<<1
	if ngram {
		key |= 1
	}
	ask := func(j int) bool {
		g := &p.groups[j]
		from, to := p.columnSpan(g, key, pathID, kind, ngram)
		// A group without the column has nothing to ask for, and the
		// groups after it are looked at.
		if to == 0 {
			return true
		}
		at := uint64(tokenfilter.Block(hash, int(g.stripes))) * g.stripe
		lo := at + from
		first := lo / pageBlocks
		end := first + 1
		if lo-first*pageBlocks+(to-from) > pageBlocks {
			end = (at+to-1)/pageBlocks + 1
		}

		return g.advisePages(first, end, p.readAhead)
	}
	p.aheadFrom(gi, ask)
}

// aheadColumnHashes asks for the pages that lookups of hashes in one column
// read in group gi and the groups after it, deduplicating stripes per group.
func (p *Part) aheadColumnHashes(gi int, pathID uint32, kind vec.Kind, hashes []uint64) {
	if len(hashes) == 1 {
		p.aheadColumn(gi, pathID, kind, hashes[0])

		return
	}
	key := uint64(pathID)<<9 | uint64(kind)<<1
	ask := func(j int) bool {
		g := &p.groups[j]
		from, to := p.columnSpan(g, key, pathID, kind, false)
		if to == 0 {
			return true
		}
		var seen [4]uint64
		asked := false
		stripes := int(g.stripes)
		span := to - from
		for _, h := range hashes {
			stripe := uint64(tokenfilter.Block(h, stripes))
			if stripe < 256 {
				word, bit := stripe>>6, uint64(1)<<(stripe&63)
				if seen[word]&bit != 0 {
					continue
				}
				seen[word] |= bit
			}
			at := stripe * g.stripe
			lo := at + from
			first := lo / pageBlocks
			end := first + 1
			if lo-first*pageBlocks+span > pageBlocks {
				end = (at+to-1)/pageBlocks + 1
			} else if g.advised[first>>6].Load()>>(first&63)&1 != 0 {
				continue
			}
			if g.advisePages(first, end, p.readAhead) {
				asked = true
			}
		}

		return asked
	}
	p.aheadFrom(gi, ask)
}

// aheadFrom asks for the pages of group gi and, when a lookup reads it for
// the first time, of the groups after it; a later lookup in the group asks
// for the one group that the scan then nears.
func (p *Part) aheadFrom(gi int, ask func(group int) bool) {
	last := min(gi+p.prefetchGroups(), len(p.groups)-1)
	if !ask(gi) {
		if last > gi {
			ask(last)
		}

		return
	}
	for j := gi + 1; j <= last; j++ {
		ask(j)
	}
}

func firstHash(hashes, prefixes []uint64) (uint64, bool) {
	if len(hashes) > 0 {
		return hashes[0], true
	}
	if len(prefixes) > 0 {
		return prefixes[0], true
	}

	return 0, false
}

func (p *Part) aheadStripeFirst(gi int, hashes, prefixes []uint64) {
	if p.readAhead == nil {
		return
	}
	h, ok := firstHash(hashes, prefixes)
	if !ok {
		return
	}
	p.aheadFrom(gi, func(j int) bool {
		g := &p.groups[j]
		stripe := uint64(tokenfilter.Block(h, int(g.stripes)))
		from := stripe * g.stripe / pageBlocks * filterPage
		to := min(((stripe+1)*g.stripe+pageBlocks-1)/pageBlocks*filterPage, g.size)

		return g.advise(from, to, p.readAhead)
	})
}

// aheadStripes asks for the stripes that lookups of hashes read in group gi
// and the groups after it, deduplicating stripes per group.
func (p *Part) aheadStripes(gi int, hashes []uint64) {
	if p.readAhead == nil || len(hashes) == 0 {
		return
	}
	if len(hashes) == 1 {
		p.aheadStripeFirst(gi, hashes, nil)

		return
	}
	p.aheadFrom(gi, func(j int) bool {
		g := &p.groups[j]
		var seen [4]uint64
		asked := false
		stripes := int(g.stripes)
		for _, h := range hashes {
			stripe := uint64(tokenfilter.Block(h, stripes))
			if stripe < 256 {
				word, bit := stripe>>6, uint64(1)<<(stripe&63)
				if seen[word]&bit != 0 {
					continue
				}
				seen[word] |= bit
			}
			from := stripe * g.stripe / pageBlocks * filterPage
			to := min(((stripe+1)*g.stripe+pageBlocks-1)/pageBlocks*filterPage, g.size)
			if g.advise(from, to, p.readAhead) {
				asked = true
			}
		}

		return asked
	})
}

// columnFilter returns which of the filters first to end of a block holds
// the tokens of the column with this path and kind, and whether it is the
// column's own; a block whose every column has its own has none for others.
func (p *Part) columnFilter(first, end int, pathID uint32, kind vec.Kind) (f int, own bool) {
	f = -1
	for ; first < end; first++ {
		e := p.filters[first*filterEntrySize:]
		if e[6]&filterNgram != 0 {
			continue
		}
		switch binary.LittleEndian.Uint32(e) {
		case noPath:
			if vec.Kind(e[4]) == 0 {
				f = first
			}
		case pathID:
			if vec.Kind(e[4]) == kind {
				return first, true
			}
		}
	}

	return f, false
}

// columnNgramFilter returns which of the n-gram filters in [first, end) holds
// the n-grams (or overflow character hashes) of (pathID, kind), falling back to
// the shared n-gram filter (noPath, 0) when the column has no own filter.
func (p *Part) columnNgramFilter(first, end int, pathID uint32, kind vec.Kind) (f int, own bool) {
	f = -1
	for ; first < end; first++ {
		e := p.filters[first*filterEntrySize:]
		if e[6]&filterNgram == 0 {
			continue
		}
		switch binary.LittleEndian.Uint32(e) {
		case noPath:
			if vec.Kind(e[4]) == 0 {
				f = first
			}
		case pathID:
			if vec.Kind(e[4]) == kind {
				return first, true
			}
		}
	}

	return f, false
}

// holdsNgrams reports whether n-gram filter f of group g may satisfy ngrams
// (or chars when f overflowed to filterCharsOnly).
func (p *Part) holdsNgrams(g *filterGroup, f int, ngrams, chars []uint64) (bool, error) {
	if len(ngrams) == 0 {
		return true, nil
	}
	if p.filters[f*filterEntrySize+6]&filterCharsOnly != 0 {
		if len(chars) == 0 {
			return true, nil
		}

		return p.holds(g, f, chars)
	}

	return p.holds(g, f, ngrams)
}

// holdsWithPrefixes reports whether filter f of group g may hold every hash
// in hashes and, when f carries prefix hashes (filterPrefix4), every hash in
// prefixes.
func (p *Part) holdsWithPrefixes(g *filterGroup, f int, hashes, prefixes []uint64) (bool, error) {
	if len(hashes) > 0 {
		if may, err := p.holds(g, f, hashes); !may || err != nil {
			return may, err
		}
	}
	if len(prefixes) > 0 && p.filters[f*filterEntrySize+6]&filterPrefix4 != 0 {
		return p.holds(g, f, prefixes)
	}

	return true, nil
}

func (p *Part) groupIndex(g *filterGroup) int {
	for i := range p.groups {
		if &p.groups[i] == g {
			return i
		}
	}

	return 0
}

// holds reports whether filter f of group g may hold every token of hashes.
func (p *Part) holds(g *filterGroup, f int, hashes []uint64) (bool, error) {
	if p.blocks == nil {
		if p.source == nil {
			return false, ErrCorrupt
		}
		fc := FilterCursor{p: p, groupIdx: -1}
		defer fc.Close()

		return fc.holds(p.groupIndex(g), g, f, hashes)
	}
	e := p.filters[f*filterEntrySize:]
	pieces, before := uint64(binary.LittleEndian.Uint32(e[8:])), uint64(binary.LittleEndian.Uint32(e[12:]))
	cells := p.filterCells(f)
	stripes := int(g.stripes)
	perStripe := uint64(cells) / g.stripes
	size := pieces / perStripe

	return p.holdsFilterHashes(g, before, cells, stripes, perStripe, size, hashes)
}

// holdsAny reports whether filter f of group g may hold at least one token of
// hashes.
func (p *Part) holdsAny(g *filterGroup, f int, hashes []uint64) (bool, error) {
	if p.blocks == nil {
		if p.source == nil {
			return false, ErrCorrupt
		}
		fc := FilterCursor{p: p, groupIdx: -1}
		defer fc.Close()

		return fc.holdsAny(p.groupIndex(g), g, f, hashes)
	}
	e := p.filters[f*filterEntrySize:]
	pieces, before := uint64(binary.LittleEndian.Uint32(e[8:])), uint64(binary.LittleEndian.Uint32(e[12:]))
	cells := p.filterCells(f)
	stripes := int(g.stripes)
	perStripe := uint64(cells) / g.stripes
	size := pieces / perStripe
	for _, h := range hashes {
		stripe := uint64(tokenfilter.Block(h, stripes))
		cell := uint64(tokenfilter.Block(h, cells))
		n := stripe*g.stripe + before + (cell-stripe*perStripe)*size
		pg := n / pageBlocks
		at := n - pg*pageBlocks
		var may bool
		if at+size <= pageBlocks {
			if g.sound[pg>>6].Load()>>(pg&63)&1 == 0 {
				if err := p.checkPages(g, n, size); err != nil {
					return false, err
				}
			}
			from := g.off + pg*filterPage + (1+at)*tokenfilter.BlockBytes
			may = tokenfilter.CellMayContain(p.blocks[from:from+size*tokenfilter.BlockBytes], h, cells)
		} else {
			if err := p.checkPages(g, n, size); err != nil {
				return false, err
			}
			may = p.splitCellMayContain(g, n, size, h, cells)
		}
		if may {
			return true, nil
		}
	}

	return false, nil
}

func verifyFilterPageCRC(page []byte) bool {
	return len(page) > 4 && crc32.Checksum(page[4:], castagnoli) == binary.LittleEndian.Uint32(page)
}

func splitCellMayContainFrom(base []byte, baseOff, groupOff, n, size, h uint64, cells int) bool {
	var buf [1024]byte
	cell := buf[:0]
	for at, end := n, n+size; at < end; {
		from := groupOff + at/pageBlocks*filterPage + (1+at%pageBlocks)*tokenfilter.BlockBytes - baseOff
		take := min(end-at, pageBlocks-at%pageBlocks)
		cell = append(cell, base[from:from+take*tokenfilter.BlockBytes]...)
		at += take
	}

	return tokenfilter.CellMayContain(cell, h, cells)
}

// checkPages checks the pages that hold the size filter blocks of group g
// from block n on against their checksums, each the first time it is read.
func (p *Part) checkPages(g *filterGroup, n, size uint64) error {
	for pg := n / pageBlocks; pg <= (n+size-1)/pageBlocks; pg++ {
		if g.sound[pg>>6].Load()>>(pg&63)&1 != 0 {
			continue
		}
		// The view of the part that reads the pages asked for and no others.
		page := p.blocks[g.off+pg*filterPage : g.off+min((pg+1)*filterPage, g.size)]
		if !verifyFilterPageCRC(page) {
			return ErrCorrupt
		}
		g.sound[pg>>6].Or(1 << (pg & 63))
	}

	return nil
}

// splitCellMayContain is CellMayContain for a cell of size filter blocks,
// from block n of group g on, that two pages or more hold.
func (p *Part) splitCellMayContain(g *filterGroup, n, size, h uint64, cells int) bool {
	return splitCellMayContainFrom(p.blocks, 0, g.off, n, size, h, cells)
}

// FilterColumns is Block.FilterColumns for block i, without opening it.
func (p *Part) FilterColumns(i int, fn func(pathID uint32, kind vec.Kind)) {
	if len(p.groups) == 0 {
		return
	}
	for _, f, end := p.blockFilters(i); f < end; f++ {
		if e := p.filters[f*filterEntrySize:]; e[6]&filterNgram == 0 && binary.LittleEndian.Uint32(e) != noPath {
			fn(binary.LittleEndian.Uint32(e), vec.Kind(e[4]))
		}
	}
}

// OwnFilter is Block.OwnFilter for block i, without opening it.
func (p *Part) OwnFilter(i int, pathID uint32, kind vec.Kind) bool {
	if len(p.groups) == 0 {
		return false
	}
	_, first, end := p.blockFilters(i)
	_, own := p.columnFilter(first, end, pathID, kind)

	return own
}

// MayContainToken is Block.MayContainToken for block i, without opening it.
func (p *Part) MayContainToken(i int, hash uint64) (bool, error) {
	hashes := [1]uint64{hash}

	return p.MayContainTokens(i, hashes[:])
}

// MayContainTokens reports whether the strings of one column of block i may
// contain every token of hashes, as far as its filters tell columns apart.
func (p *Part) MayContainTokens(i int, hashes []uint64) (bool, error) {
	return p.MayContainWithPrefixes(i, hashes, nil)
}

// MayContainWithPrefixes reports whether the strings of one column of block i
// may contain every token of hashes and every prefix of prefixes.
func (p *Part) MayContainWithPrefixes(i int, hashes, prefixes []uint64) (bool, error) {
	if len(p.groups) == 0 || (len(hashes) == 0 && len(prefixes) == 0) {
		return true, nil
	}
	g, f, end := p.blockFilters(i)
	p.aheadStripeFirst(p.groupOf(i), hashes, prefixes)
	for ; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 || (binary.LittleEndian.Uint32(e) == noPath && vec.Kind(e[4]) == vec.KindInt) {
			continue
		}
		if may, err := p.holdsWithPrefixes(g, f, hashes, prefixes); may || err != nil {
			return may, err
		}
	}

	return false, nil
}

// MayContainProbe reports whether the strings of at least one column of block i
// may satisfy fp across token, prefix, and n-gram filters.
func (p *Part) MayContainProbe(i int, fp FilterProbe) (bool, error) {
	wantWords := len(fp.Hashes) > 0 || len(fp.Prefixes) > 0
	wantNgrams := p.hasNgrams && len(fp.Ngrams) > 0
	if len(p.groups) == 0 || (!wantWords && !wantNgrams) {
		return true, nil
	}
	if !wantNgrams {
		return p.MayContainWithPrefixes(i, fp.Hashes, fp.Prefixes)
	}
	g, first, end := p.blockFilters(i)
	if !wantWords {
		p.aheadStripeFirst(p.groupOf(i), fp.Ngrams, fp.Chars)
		for f := first; f < end; f++ {
			if p.filters[f*filterEntrySize+6]&filterNgram == 0 {
				continue
			}
			if may, err := p.holdsNgrams(g, f, fp.Ngrams, fp.Chars); may || err != nil {
				return may, err
			}
		}

		return false, nil
	}
	p.aheadStripeFirst(p.groupOf(i), fp.Hashes, fp.Prefixes)
	for f := first; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 || (binary.LittleEndian.Uint32(e) == noPath && vec.Kind(e[4]) == vec.KindInt) {
			continue
		}
		may, err := p.holdsWithPrefixes(g, f, fp.Hashes, fp.Prefixes)
		if err != nil {
			return false, err
		}
		if !may {
			continue
		}
		path, kind := binary.LittleEndian.Uint32(e), vec.Kind(e[4])
		if fn, _ := p.columnNgramFilter(first, end, path, kind); fn >= 0 {
			may, err = p.holdsNgrams(g, fn, fp.Ngrams, fp.Chars)
			if err != nil {
				return false, err
			}
			if may {
				return true, nil
			}
		}
	}

	return false, nil
}

// MayContainAnyToken reports whether the strings of any column of block i may
// contain at least one token of hashes.
func (p *Part) MayContainAnyToken(i int, hashes []uint64) (bool, error) {
	if len(hashes) == 0 || len(p.groups) == 0 {
		return true, nil
	}
	g, f, end := p.blockFilters(i)
	p.aheadStripes(p.groupOf(i), hashes)
	for ; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 || (binary.LittleEndian.Uint32(e) == noPath && vec.Kind(e[4]) == vec.KindInt) {
			continue
		}
		if may, err := p.holdsAny(g, f, hashes); may || err != nil {
			return may, err
		}
	}

	return false, nil
}

// blockFilters returns the filter group of block i and the range of its
// filters among the part's.
func (p *Part) blockFilters(i int) (g *filterGroup, first, end int) {
	e := p.index[i*indexEntrySize:]
	end = len(p.filters) / filterEntrySize
	if len(e) > indexEntrySize {
		end = int(binary.LittleEndian.Uint32(e[indexEntrySize+36:]))
	}

	return &p.groups[binary.LittleEndian.Uint32(e[32:])], int(binary.LittleEndian.Uint32(e[36:])), end
}

// cellOf returns where the cell of hash in filter f of group g begins among
// the filter blocks of the group, and its blocks.
func (p *Part) cellOf(g *filterGroup, f int, hash uint64) (n, size uint64) {
	e := p.filters[f*filterEntrySize:]
	pieces, before := uint64(binary.LittleEndian.Uint32(e[8:])), uint64(binary.LittleEndian.Uint32(e[12:]))
	cells := uint64(p.filterCells(f))
	perStripe := cells / g.stripes
	size = pieces / perStripe
	stripe := uint64(tokenfilter.Block(hash, int(g.stripes)))
	cell := uint64(tokenfilter.Block(hash, int(cells)))

	return stripe*g.stripe + before + (cell-stripe*perStripe)*size, size
}

// filterCells returns the number of cells of filter f.
func (p *Part) filterCells(f int) int { return 1 << p.filters[f*filterEntrySize+5] }

// filterBlocks returns the number of filter blocks of filter f of group g.
func (p *Part) filterBlocks(g *filterGroup, f int) int {
	return int(uint64(binary.LittleEndian.Uint32(p.filters[f*filterEntrySize+8:])) * g.stripes)
}

// pages returns the number of pages of the group.
func (g *filterGroup) pages() int { return int((g.size + filterPage - 1) / filterPage) }

// appendFilter appends filter f of group g, put together from its pieces,
// to dst and reports whether the pages it read match their checksums.
// verified marks the pages of the group that are known to match.
func (p *Part) appendFilter(dst []byte, g *filterGroup, f int, verified vec.Bitmap) ([]byte, bool) {
	e := p.filters[f*filterEntrySize:]
	pieces, before := uint64(binary.LittleEndian.Uint32(e[8:])), uint64(binary.LittleEndian.Uint32(e[12:]))
	var group []byte
	if p.blocks != nil {
		group = p.blocks[g.off : g.off+g.size]
	} else {
		if p.source == nil {
			return dst, false
		}
		view, err := p.source.PinRange(context.Background(), int64(g.off), int64(g.size))
		if err != nil || uint64(len(view.Data)) != g.size {
			view.Release()

			return dst, false
		}
		defer view.Release()
		group = view.Data
	}
	for k := uint64(0); k < g.stripes; k++ {
		for n, end := k*g.stripe+before, k*g.stripe+before+pieces; n < end; {
			page := n / pageBlocks
			read := group[page*filterPage : min((page+1)*filterPage, g.size)]
			if !verified.Get(int(page)) {
				if crc32.Checksum(read[4:], castagnoli) != binary.LittleEndian.Uint32(read) {
					return dst, false
				}
				verified.Set(int(page))
			}
			from := (1 + n%pageBlocks) * tokenfilter.BlockBytes
			take := min(end-n, pageBlocks-n%pageBlocks)
			dst = append(dst, read[from:from+take*tokenfilter.BlockBytes]...)
			n += take
		}
	}

	return dst, true
}

func grow[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}

	return s[:n]
}

// Decode materializes a column into dst, one slot per row, leaving dst with
// no reference to the part's bytes.
func (b *Block) Decode(ref *ColumnRef, dst *vec.Column) error {
	return b.decode(ref, dst, false)
}

// DecodeValues is Decode with one slot per value: slot i of a column with
// gaps holds the value of the i-th row that Valid marks.
func (b *Block) DecodeValues(ref *ColumnRef, dst *vec.Column) error {
	return b.decode(ref, dst, true)
}

// DecodePresence fills dst with which rows hold a value of the column and
// with nothing else, for counting values and testing presence without
// decoding them; Valid is nil when every row holds one.
func (b *Block) DecodePresence(ref *ColumnRef, dst *vec.Column) error {
	if ref.bad {
		return ErrCorrupt
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, b.Rows, vec.Flat, nil
	if ref.flags&flagSparse == 0 {
		return nil
	}
	if b.part.readAhead != nil && int64(ref.presence) >= b.part.minReadSize() {
		b.spans = b.presenceSpans(b.spans[:0], ref)
		b.advise(b.spans)
	}
	section, err := b.presenceSpan(ref)
	if err != nil {
		return err
	}
	rest, err := b.readInlinePresence(section, ref.Count, dst)
	if err != nil || len(rest) != 0 {
		return ErrCorrupt
	}

	return nil
}

// DecodeLengths fills dst with the UTF-8 byte lengths of a string column (as
// KindInt, Layout Const or Flat, with Valid set iff sparse) without reading or
// decompressing string text blobs or pages. It reports ok == false for
// non-string columns and encodings that must be decoded in full so callers can
// fall back to Decode.
func (b *Block) DecodeLengths(ref *ColumnRef, dst *vec.Column) (bool, error) {
	if ref.bad {
		return false, ErrCorrupt
	}
	if ref.Kind != vec.KindString {
		return false, nil
	}
	switch ref.enc {
	case encConst:
		if ref.flags&flagSparse != 0 {
			if err := b.DecodePresence(ref, dst); err != nil {
				return false, err
			}
		} else {
			dst.Valid = nil
		}
		dst.Kind, dst.Rows, dst.Layout = vec.KindInt, b.Rows, vec.Const
		dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
		dst.Ints = append(dst.Ints[:0], int64(len(ref.constVal)))

		return true, nil
	case encFlat:
		if ref.Blob() {
			return false, nil
		}
		paged := ref.flags&flagPaged != 0
		var src []byte
		var err error
		if paged {
			if b.part.readAhead != nil {
				minRead := b.part.minReadSize()
				b.spans = b.spans[:0]
				if ref.flags&flagSharedPresence != 0 && int64(ref.presence) >= minRead {
					b.spans = b.presenceSpans(b.spans, ref)
				}
				if int64(ref.front) >= minRead {
					b.spans = b.frontSpans(b.spans, ref)
				}
				b.advise(b.spans)
			}
			src, err = b.frontSpan(ref)
		} else {
			src, err = b.chunk(ref)
		}
		if err != nil {
			return false, err
		}
		dst.Kind, dst.Rows, dst.Layout, dst.Valid = vec.KindInt, b.Rows, vec.Flat, nil
		dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
		sparse := ref.flags&flagSparse != 0
		if sparse {
			if src, err = b.readColPresence(ref, src, ref.Count, dst); err != nil {
				return false, err
			}
		}
		hasPF := ref.flags&flagPageFilter != 0
		if len(src) > 0 && src[0] == intConst {
			at, n := binary.Uvarint(src[1:])
			if n <= 0 || (paged && !pagedFrontTailOK(src[1+n:], hasPF)) {
				return false, ErrCorrupt
			}
			v := unzigzag(at)
			if v < 0 {
				return false, ErrCorrupt
			}
			dst.Layout = vec.Const
			dst.Ints = append(dst.Ints[:0], v)

			return true, nil
		}
		if !sparse {
			lens, rest, err := readInts(dst.Ints, src, ref.Count, b.d)
			if err != nil {
				return false, err
			}
			if !nonNegative(lens) || (paged && !pagedFrontTailOK(rest, hasPF)) {
				return false, ErrCorrupt
			}
			dst.Ints = lens

			return true, nil
		}
		lens, rest, err := readInts(b.d.ints, src, ref.Count, b.d)
		if err != nil {
			return false, err
		}
		b.d.ints = lens
		if !nonNegative(lens) || (paged && !pagedFrontTailOK(rest, hasPF)) {
			return false, ErrCorrupt
		}
		dst.Ints = grow(dst.Ints, b.Rows)
		clear(dst.Ints)
		spread(dst.Ints, lens, dst.Valid)

		return true, nil
	case encDict:
		paged := ref.flags&flagPaged != 0
		var front []byte
		var err error
		if paged {
			if b.part.readAhead != nil {
				minRead := b.part.minReadSize()
				b.spans = b.spans[:0]
				if ref.flags&flagSharedPresence != 0 && int64(ref.presence) >= minRead {
					b.spans = b.presenceSpans(b.spans, ref)
				}
				if int64(ref.front) >= minRead {
					b.spans = b.frontSpans(b.spans, ref)
				}
				b.advise(b.spans)
			}
			front, err = b.frontSpan(ref)
		} else {
			front, err = b.headSpan(ref)
		}
		if err != nil {
			return false, err
		}
		dst.Kind, dst.Rows, dst.Layout, dst.Valid = vec.KindInt, b.Rows, vec.Flat, nil
		dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
		sparse := ref.flags&flagSparse != 0
		rest := front
		if sparse {
			if rest, err = b.readColPresence(ref, rest, ref.Count, dst); err != nil {
				return false, err
			}
		}
		size, n := binary.Uvarint(rest)
		if n <= 0 || size < 2 || size > maxDictSize {
			return false, ErrCorrupt
		}
		rest = rest[n:]
		hasPF := ref.flags&flagPageFilter != 0
		if len(rest) > 0 && rest[0] == intConst {
			at, m := binary.Uvarint(rest[1:])
			if m <= 0 || (paged && !pagedFrontTailOK(rest[1+m:], hasPF)) {
				return false, ErrCorrupt
			}
			v := unzigzag(at)
			if v < 0 {
				return false, ErrCorrupt
			}
			dst.Layout = vec.Const
			dst.Ints = append(dst.Ints[:0], v)

			return true, nil
		}
		entryLens, restAfter, err := readInts(b.d.ints, rest, int(size), b.d)
		if err != nil {
			return false, err
		}
		b.d.ints = entryLens
		if !nonNegative(entryLens) || (paged && !pagedFrontTailOK(restAfter, hasPF)) {
			return false, ErrCorrupt
		}
		first := entryLens[0]
		allEqual := true
		for _, l := range entryLens[1:] {
			if l != first {
				allEqual = false

				break
			}
		}
		if allEqual {
			dst.Layout = vec.Const
			dst.Ints = append(dst.Ints[:0], first)

			return true, nil
		}
		if b.part.readAhead != nil && ref.length > ref.head && int64(ref.length-ref.head) >= b.part.minReadSize() {
			word, bit := soundBit(b.part.advisedCodes, ref.slot)
			if word.Load()&bit == 0 && b.part.advised[ref.slot>>6].Load()&bit == 0 {
				word.Or(bit)
				b.spans = append(b.spans[:0], [2]uint32{ref.off + ref.head, ref.off + ref.length})
				b.advise(b.spans)
			}
		}
		codes, err := b.codesSpan(ref)
		if err != nil {
			return false, err
		}
		if err := b.gatherDictLengths(codes, size, ref.Count, sparse, entryLens, dst); err != nil {
			return false, err
		}

		return true, nil
	case encShared:
		d, ok := b.part.Dictionary(ref.PathID)
		if !ok {
			return false, ErrCorrupt
		}
		if d.Odd() {
			return false, nil
		}
		if ref.flags&flagSparse != 0 {
			if err := b.DecodePresence(ref, dst); err != nil {
				return false, err
			}
		} else {
			dst.Valid = nil
		}
		dst.Kind, dst.Rows, dst.Layout = vec.KindInt, b.Rows, vec.Const
		dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
		dst.Ints = append(dst.Ints[:0], int64(d.reader.stride))

		return true, nil
	}

	return false, nil
}

// gatherDictLengths unpacks the codes section src of a dictionary column and
// gathers entryLens[code] directly into dst.Ints.
func (b *Block) gatherDictLengths(src []byte, size uint64, count int, sparse bool, entryLens []int64, dst *vec.Column) error {
	if len(src) == 0 {
		return ErrCorrupt
	}
	mode, codes := src[0], src[1:]
	width := uint(bits.Len64(size - 1))
	if mode == codesPacked && len(codes) != packedSize(count, width) || mode > codesRuns {
		return ErrCorrupt
	}
	dst.Ints = grow(dst.Ints, b.Rows)
	out := dst.Ints[:b.Rows]
	if size <= 256 {
		b.d.codes8 = grow(b.d.codes8, count)
		cs := b.d.codes8[:count]
		if !readCodes(cs, codes, mode, width, int(size), unpack8) {
			return ErrCorrupt
		}
		var lut [256]int64
		copy(lut[:], entryLens)
		if !sparse {
			n := len(out)
			c := cs[:n]
			i := 0
			for ; i+3 < n; i += 4 {
				o := out[i : i+4 : i+4]
				w := c[i : i+4 : i+4]
				o[0] = lut[w[0]]
				o[1] = lut[w[1]]
				o[2] = lut[w[2]]
				o[3] = lut[w[3]]
			}
			for ; i < n; i++ {
				out[i] = lut[c[i]]
			}

			return nil
		}
		clear(out)
		k := 0
		for wi, w := range dst.Valid {
			base := wi << 6
			for ; w != 0; w &= w - 1 {
				out[base+bits.TrailingZeros64(w)] = lut[cs[k]]
				k++
			}
		}

		return nil
	}
	b.d.codes16 = grow(b.d.codes16, count)
	cs := b.d.codes16[:count]
	if !readCodes(cs, codes, mode, width, int(size), unpack16) {
		return ErrCorrupt
	}
	if !sparse {
		n := len(out)
		c := cs[:n]
		i := 0
		for ; i+3 < n; i += 4 {
			o := out[i : i+4 : i+4]
			w := c[i : i+4 : i+4]
			o[0] = entryLens[w[0]]
			o[1] = entryLens[w[1]]
			o[2] = entryLens[w[2]]
			o[3] = entryLens[w[3]]
		}
		for ; i < n; i++ {
			out[i] = entryLens[c[i]]
		}

		return nil
	}
	clear(out)
	k := 0
	for wi, w := range dst.Valid {
		base := wi << 6
		for ; w != 0; w &= w - 1 {
			out[base+bits.TrailingZeros64(w)] = entryLens[cs[k]]
			k++
		}
	}

	return nil
}

// DecodeCodes fills dst with the codes of a dictionary column and with which
// rows hold a value, without reading the entries: dst gets Layout Dict and its
// codes, and no Data or Offsets. It returns the number of entries, and reports
// false, leaving dst as it was, for a column held otherwise. A paged column
// that every row holds and that has an index of its words takes the number of
// entries from the index, whose lists range over them, and reads nothing before
// its codes.
func (b *Block) DecodeCodes(ref *ColumnRef, dst *vec.Column) (int, bool, error) {
	if ref.bad {
		return 0, false, ErrCorrupt
	}
	if ref.enc != encDict {
		return 0, false, nil
	}
	b.aheadCodes(ref)
	codes, err := b.codesSpan(ref)
	if err != nil {
		return 0, true, err
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, b.Rows, vec.Dict, nil
	dst.Data, dst.Offsets, dst.Codes8, dst.Codes16 = dst.Data[:0], dst.Offsets[:0], dst.Codes8[:0], dst.Codes16[:0]
	sparse := ref.flags&flagSparse != 0
	var size uint64
	if ref.index > 0 && !sparse && (ref.flags&flagPaged != 0 || b.hasWords(ref) || b.hasGroupWordDirsReady(ref)) {
		x, err := b.Words(ref)
		if err != nil {
			return 0, true, err
		}
		size = uint64(x.Universe())
	} else {
		var rest []byte
		if ref.flags&flagPaged != 0 {
			rest, err = b.frontSpan(ref)
		} else {
			rest, err = b.headSpan(ref)
		}
		if err != nil {
			return 0, true, err
		}
		if sparse {
			if rest, err = b.readColPresence(ref, rest, ref.Count, dst); err != nil {
				return 0, true, err
			}
		}
		var n int
		if size, n = binary.Uvarint(rest); n <= 0 {
			return 0, true, ErrCorrupt
		}
	}
	if size < 2 || size > maxDictSize {
		return 0, true, ErrCorrupt
	}

	return int(size), true, b.readDictCodes(codes, size, ref.Count, sparse, b.Rows, dst)
}

// CountDictCodes sums table[code] across the ref.Count valid rows of an encDict
// column without materializing a row codes slice or reading column presence.
// len(table) must equal the dictionary entry count, and each entry holds 0 or 1.
func (b *Block) CountDictCodes(ref *ColumnRef, table []uint8) (int, error) {
	if ref.bad || ref.enc != encDict || len(table) < 2 || len(table) > maxDictSize {
		return 0, ErrCorrupt
	}
	b.aheadCodes(ref)
	src, err := b.codesSpan(ref)
	if err != nil {
		return 0, err
	}
	if len(src) == 0 {
		return 0, ErrCorrupt
	}
	mode, codes := src[0], src[1:]
	size := len(table)
	width := uint(bits.Len64(uint64(size - 1)))
	if mode == codesPacked {
		if len(codes) != packedSize(ref.Count, width) {
			return 0, ErrCorrupt
		}
		var total int
		var ok bool
		if size <= 256 {
			total, ok = countPacked8(codes, ref.Count, width, table)
		} else {
			total, ok = countPacked16(codes, ref.Count, width, table)
		}
		if !ok {
			return 0, ErrCorrupt
		}

		return total, nil
	}
	if mode != codesRuns {
		return 0, ErrCorrupt
	}
	n, total := 0, 0
	for len(codes) > 0 {
		code, a := binary.Uvarint(codes)
		if a <= 0 {
			return 0, ErrCorrupt
		}
		run, c := binary.Uvarint(codes[a:])
		if c <= 0 || code >= uint64(size) || run == 0 || run > uint64(ref.Count-n) {
			return 0, ErrCorrupt
		}
		codes = codes[a+c:]
		if table[code] != 0 {
			total += int(run)
		}
		n += int(run)
	}
	if n != ref.Count {
		return 0, ErrCorrupt
	}

	return total, nil
}

// DecodeEntries fills dst with the distinct values of a string or variant
// column held as a dictionary or a constant, in byte order, one per row of
// a flat column, without reading which rows hold which; it reports false,
// leaving dst as it was, for a column held otherwise.
func (b *Block) DecodeEntries(ref *ColumnRef, dst *vec.Column) (bool, error) {
	if ref.bad {
		return false, ErrCorrupt
	}
	if (ref.Kind != vec.KindString && ref.Kind != vec.KindVariant) || (ref.enc != encConst && ref.enc != encDict) {
		return false, nil
	}
	dst.Kind, dst.Layout, dst.Valid = ref.Kind, vec.Flat, nil
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
	if ref.enc == encConst {
		dst.Rows = 1
		dst.Data = append(dst.Data[:0], ref.constVal...)
		dst.Offsets = append(dst.Offsets[:0], 0, uint32(len(dst.Data)))

		return true, nil
	}
	chunk, err := b.headSpan(ref)
	if err != nil {
		return false, err
	}
	if rest, ok := skipInlinePresence(ref, chunk); !ok {
		return false, ErrCorrupt
	} else {
		chunk = rest
	}
	size, _, err := b.readEntries(chunk, dst, ref.flags&flagPaged != 0, ref.flags&flagPageFilter != 0)
	if err != nil {
		return false, err
	}
	dst.Rows, dst.Layout = int(size), vec.Flat

	return true, nil
}

// decodeTimes fills dst with the times of the rows in the unit whose power
// of ten is the chunk.
func (b *Block) decodeTimes(chunk []byte, sparse bool, dst *vec.Column) error {
	times, ok := b.Column(0, vec.KindInt)
	if len(chunk) != 1 || int(chunk[0]) >= len(timeUnits) || timeUnits[chunk[0]] == 0 || sparse || !ok || times.enc == encTime {
		return ErrCorrupt
	}
	if err := b.decode(times, dst, false); err != nil {
		return err
	}
	if unit := timeUnits[chunk[0]]; unit != 1 {
		for i := range dst.Ints {
			dst.Ints[i] /= unit
		}
	}

	return nil
}

func (b *Block) decode(ref *ColumnRef, dst *vec.Column, byValue bool) error {
	if ref.bad {
		return ErrCorrupt
	}
	chunk, err := b.chunk(ref)
	if err != nil {
		return err
	}
	rows, count := b.Rows, ref.Count
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, rows, vec.Flat, nil
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
	sparse := ref.flags&flagSparse != 0
	if sparse {
		var err error
		if chunk, err = b.readColPresence(ref, chunk, count, dst); err != nil {
			return err
		}
	}
	// By value, a column is laid out as one without gaps over its values.
	slots := rows
	if byValue && sparse {
		slots, sparse = count, false
	}

	switch ref.Kind {
	case vec.KindNull:
		return nil
	case vec.KindBool:
		return b.decodeBools(ref, chunk, sparse, slots, dst)
	case vec.KindInt:
		if ref.enc == encConst {
			dst.Layout = vec.Const
			dst.Ints = append(dst.Ints[:0], ref.MinInt)

			return nil
		}
		if ref.enc == encTime {
			return b.decodeTimes(chunk, sparse, dst)
		}
		if !sparse {
			vals, _, err := readInts(dst.Ints, chunk, count, b.d)
			dst.Ints = vals

			return err
		}
		vals, _, err := readInts(b.d.ints, chunk, count, b.d)
		if err != nil {
			return err
		}
		b.d.ints = vals
		dst.Ints = grow(dst.Ints, rows)
		clear(dst.Ints)
		spread(dst.Ints, vals, dst.Valid)

		return nil
	case vec.KindFloat:
		return b.decodeFloats(ref, chunk, sparse, slots, dst)
	}

	return b.decodeBytes(ref, chunk, sparse, slots, dst)
}

// readColPresence fills dst.Valid from the presence of ref, which lies in
// the block's shared-presence region when flagSharedPresence is set and at
// the start of chunk otherwise, and returns what follows it in chunk.
func (b *Block) readColPresence(ref *ColumnRef, chunk []byte, count int, dst *vec.Column) ([]byte, error) {
	if ref.flags&flagSharedPresence != 0 {
		section, err := b.presenceSpan(ref)
		if err != nil {
			return nil, err
		}
		rest, err := b.readInlinePresence(section, count, dst)
		if err != nil || len(rest) != 0 {
			return nil, ErrCorrupt
		}

		return chunk, nil
	}
	if uint64(ref.presence) > uint64(len(chunk)) {
		return nil, ErrCorrupt
	}
	rest, err := b.readInlinePresence(chunk[:ref.presence], count, dst)
	if err != nil || len(rest) != 0 {
		return nil, ErrCorrupt
	}

	return chunk[ref.presence:], nil
}

// readInlinePresence fills dst.Valid from a presence section (bitmap, list or
// holes) at the start of section and returns what follows.
func (b *Block) readInlinePresence(section []byte, count int, dst *vec.Column) ([]byte, error) {
	if len(section) == 0 {
		return nil, ErrCorrupt
	}
	mode := section[0]
	payload, rest, _, err := readBlob(section[1:], &b.d.zbuf)
	if err != nil {
		return nil, err
	}
	if err := b.decodePresence(mode, payload, count, dst); err != nil {
		return nil, err
	}

	return rest, nil
}

func (b *Block) decodePresence(mode byte, payload []byte, count int, dst *vec.Column) error {
	rows := b.Rows
	valid := dst.UseValid(rows)
	switch mode {
	case presenceList, presenceHoles:
		listed := count
		if mode == presenceHoles {
			listed = rows - count
			valid.SetAll(rows)
		}
		if len(payload) != 2*listed {
			return ErrCorrupt
		}
		prev := -1
		for i := 0; i < listed; i++ {
			r := int(binary.LittleEndian.Uint16(payload[2*i:]))
			if r <= prev || r >= rows {
				return ErrCorrupt
			}
			prev = r
			valid[r>>6] ^= 1 << (uint(r) & 63)
		}
	case presenceBitmap:
		if len(payload) != (rows+7)/8 {
			return ErrCorrupt
		}
		for i, v := range payload {
			valid[i>>3] |= uint64(v) << (8 * (uint(i) & 7))
		}
		if tail := uint(rows) & 63; tail != 0 && valid[len(valid)-1]>>tail != 0 {
			return ErrCorrupt
		}
		if valid.Count() != count {
			return ErrCorrupt
		}
	default:
		return ErrCorrupt
	}

	return nil
}

// positions returns the rows of valid in order.
func (b *Block) positions(valid vec.Bitmap) []uint32 {
	b.pos = valid.AppendSet(b.pos[:0])

	return b.pos
}

func (b *Block) decodeBools(ref *ColumnRef, chunk []byte, sparse bool, rows int, dst *vec.Column) error {
	count := ref.Count
	if ref.enc == encConst {
		if len(ref.constVal) != 1 {
			return ErrCorrupt
		}
		dst.Layout = vec.Const
		dst.Bools = append(dst.Bools[:0], uint64(ref.constVal[0]&1))

		return nil
	}
	payload, _, _, err := readBlob(chunk, &b.d.zbuf)
	if err != nil || len(payload) != (count+7)/8 {
		return ErrCorrupt
	}
	dst.Bools = grow(dst.Bools, vec.BitmapWords(rows))
	clear(dst.Bools)
	var pos []uint32
	if sparse {
		pos = b.positions(dst.Valid)
	}
	for i := 0; i < count; i++ {
		if payload[i>>3]&(1<<(uint(i)&7)) == 0 {
			continue
		}
		if sparse {
			dst.Bools.Set(int(pos[i]))
		} else {
			dst.Bools.Set(i)
		}
	}

	return nil
}

func (b *Block) decodeFloats(ref *ColumnRef, chunk []byte, sparse bool, rows int, dst *vec.Column) error {
	count := ref.Count
	if ref.enc == encConst {
		if len(ref.constVal) != 8 {
			return ErrCorrupt
		}
		dst.Layout = vec.Const
		dst.Floats = append(dst.Floats[:0], math.Float64frombits(binary.LittleEndian.Uint64(ref.constVal)))

		return nil
	}
	payload, _, _, err := readBlob(chunk, &b.d.zbuf)
	if err != nil || len(payload) != 8*count {
		return ErrCorrupt
	}
	dst.Floats = grow(dst.Floats, rows)
	var pos []uint32
	if sparse {
		clear(dst.Floats)
		pos = b.positions(dst.Valid)
	}
	for i := 0; i < count; i++ {
		v := math.Float64frombits(binary.LittleEndian.Uint64(payload[8*i:]))
		if sparse {
			dst.Floats[pos[i]] = v
		} else {
			dst.Floats[i] = v
		}
	}

	return nil
}

func (b *Block) decodeBytes(ref *ColumnRef, chunk []byte, sparse bool, rows int, dst *vec.Column) error {
	count := ref.Count
	switch ref.enc {
	case encConst:
		dst.Layout = vec.Const
		dst.Data = append(dst.Data[:0], ref.constVal...)
		dst.Offsets = append(dst.Offsets[:0], 0, uint32(len(dst.Data)))

		return nil
	case encFlat:
		if ref.Blob() {
			return b.decodeBlob(ref, chunk, sparse, rows, dst)
		}
		lens, rest, err := readInts(b.d.ints, chunk, count, b.d)
		if err != nil {
			return err
		}
		b.d.ints = lens
		if ref.flags&flagPageFilter != 0 {
			var ok bool
			if rest, _, ok = skipPageFilter(rest); !ok {
				return ErrCorrupt
			}
		}
		if err := b.readData(rest, dst, ref.flags&flagPaged != 0); err != nil {
			return err
		}
		dst.Offsets = grow(dst.Offsets, rows+1)
		off := uint64(0)
		if !sparse {
			for i, n := range lens {
				dst.Offsets[i] = uint32(off)
				off += uint64(n)
			}
		} else {
			next := 0
			for r := 0; r < rows; r++ {
				dst.Offsets[r] = uint32(off)
				if dst.Valid.Get(r) {
					off += uint64(lens[next])
					next++
				}
			}
		}
		dst.Offsets[rows] = uint32(off)
		if off != uint64(len(dst.Data)) || !nonNegative(lens) {
			return ErrCorrupt
		}

		return nil
	case encDict:
		return b.decodeDict(chunk, count, sparse, rows, ref.flags&flagCounts != 0, ref.flags&flagPaged != 0, ref.flags&flagPageFilter != 0, dst)
	case encTimed:
		if ref.Kind == vec.KindString {
			return b.decodeTimed(ref, sparse, rows, dst)
		}
	case encShared:
		if ref.Kind == vec.KindString {
			return b.decodeShared(ref, chunk, sparse, rows, dst)
		}
	case encSharedResidual:
		if ref.Kind == vec.KindString && b.part.incompatFlags&IncompatSharedResidual != 0 {
			return b.decodeSharedResidual(ref, chunk, sparse, rows, dst)
		}
	}

	return ErrCorrupt
}

// dataSize returns the bytes Decode puts in Data for a string or variant
// column, or 0 when the chunk does not say.
func (b *Block) dataSize(ref *ColumnRef) uint32 {
	if ref.bad || ref.Blob() || ref.Kind != vec.KindString && ref.Kind != vec.KindVariant {
		return 0
	}
	switch ref.enc {
	case encConst:
		return uint32(len(ref.constVal))
	case encTimed:
		return b.timedDataSize(ref)
	case encShared:
		if d, ok := b.part.Dictionary(ref.PathID); ok {
			return uint32(ref.Count * d.reader.stride)
		}

		return 0
	case encSharedResidual:
		if d, ok := b.part.Dictionary(ref.PathID); ok {
			if rc, rawLen, ok := b.sharedResidualDataSize(ref); ok {
				return uint32(uint64(ref.Count-rc)*uint64(d.reader.stride) + uint64(rawLen))
			}

			return uint32(ref.Count * d.reader.stride)
		}

		return 0
	}
	chunk, err := b.span(ref.off, ref.length)
	if err != nil {
		return 0
	}
	chunk, ok := skipInlinePresence(ref, chunk)
	values := ref.Count
	if ok && ref.enc == encDict {
		size, n := binary.Uvarint(chunk)
		if ok = n > 0 && size <= maxDictSize; ok {
			chunk, values = chunk[n:], int(size)
		}
	}
	if ok {
		chunk, ok = skipInts(chunk, values)
	}
	if ok && ref.flags&flagPageFilter != 0 {
		chunk, _, ok = skipPageFilter(chunk)
	}
	if !ok {
		return 0
	}
	if ref.flags&flagPaged != 0 {
		return pagedSize(chunk)
	}
	_, size, _ := skipBlob(chunk)

	return size
}

// skipBlob returns the bytes after the section at the start of src and the
// size of its payload once decoded.
func skipBlob(src []byte) (rest []byte, rawLen uint32, ok bool) {
	head, n := binary.Uvarint(src)
	if n <= 0 {
		return nil, 0, false
	}
	src = src[n:]
	size, raw := head>>2, head>>2
	if head&3 != blobStored {
		if raw, n = binary.Uvarint(src); n <= 0 {
			return nil, 0, false
		}
		src = src[n:]
	}
	if size > uint64(len(src)) || raw > maxSectionSize {
		return nil, 0, false
	}

	return src[size:], uint32(raw), true
}

// skipInts returns the bytes after the integer section of count values at
// the start of src.
func skipInts(src []byte, count int) ([]byte, bool) {
	if len(src) == 0 {
		return nil, false
	}
	mode := src[0]
	src = src[1:]
	switch mode {
	case intConst, intBytes8, intBytes16:
		_, n := binary.Uvarint(src)
		if n <= 0 {
			return nil, false
		}
		if mode == intConst {
			return src[n:], true
		}
		rest, _, ok := skipBlob(src[n:])

		return rest, ok
	case intScaled:
		_, a := binary.Uvarint(src)
		if a <= 0 {
			return nil, false
		}
		_, b := binary.Uvarint(src[a:])
		if b <= 0 {
			return nil, false
		}

		return skipInts(src[a+b:], count)
	case intPlanes:
		return skipPlanes(src, count)
	case intFrames, intDeltaFrames:
		for start := 0; start < count; start += frameLen {
			_, n := binary.Uvarint(src)
			if n <= 0 || len(src) <= n {
				return nil, false
			}
			need := (min(frameLen, count-start)*int(src[n]) + 7) / 8
			if src[n] > 64 || need > len(src)-n-1 {
				return nil, false
			}
			src = src[n+1+need:]
		}

		return src, true
	}

	return nil, false
}

func nonNegative(vals []int64) bool {
	var a0, a1, a2, a3 int64
	i := 0
	for ; i+3 < len(vals); i += 4 {
		w := vals[i : i+4 : i+4]
		a0 |= w[0]
		a1 |= w[1]
		a2 |= w[2]
		a3 |= w[3]
	}
	acc := a0 | a1 | a2 | a3
	for ; i < len(vals); i++ {
		acc |= vals[i]
	}

	return acc >= 0
}

// readData decodes the section at the start of src, paged or not, into
// dst.Data.
func (b *Block) readData(src []byte, dst *vec.Column, paged bool) error {
	if paged {
		_, _, err := readPages(src, &dst.Data, &b.d.pages)

		return err
	}
	payload, _, stored, err := readBlob(src, &dst.Data)
	if err != nil {
		return err
	}
	if stored {
		dst.Data = append(dst.Data[:0], payload...)
	}

	return nil
}

// readEntries fills dst with the entries of the dictionary at the start of
// chunk and returns their number and what follows them.
func (b *Block) readEntries(chunk []byte, dst *vec.Column, paged, hasPageFilter bool) (size uint64, rest []byte, err error) {
	size, n := binary.Uvarint(chunk)
	if n <= 0 || size < 2 || size > maxDictSize {
		return 0, nil, ErrCorrupt
	}
	lens, rest, err := readInts(b.d.ints, chunk[n:], int(size), b.d)
	if err != nil {
		return 0, nil, err
	}
	b.d.ints = lens
	if hasPageFilter {
		var ok bool
		if rest, _, ok = skipPageFilter(rest); !ok {
			return 0, nil, ErrCorrupt
		}
	}
	if paged {
		_, rest, err = readPages(rest, &dst.Data, &b.d.pages)
	} else {
		var payload []byte
		var stored bool
		payload, rest, stored, err = readBlob(rest, &dst.Data)
		if err == nil && stored {
			dst.Data = append(dst.Data[:0], payload...)
		}
	}
	if err != nil {
		return 0, nil, err
	}
	dst.Offsets = grow(dst.Offsets, int(size)+1)
	off := uint64(0)
	for i, l := range lens {
		dst.Offsets[i] = uint32(off)
		off += uint64(l)
	}
	dst.Offsets[size] = uint32(off)
	if off != uint64(len(dst.Data)) || !nonNegative(lens) {
		return 0, nil, ErrCorrupt
	}
	dst.Layout = vec.Dict

	return size, rest, nil
}

// skipCounts returns what follows the rows of n dictionary entries.
func skipCounts(src []byte, n int) ([]byte, bool) {
	for ; n > 0; n-- {
		_, used := binary.Uvarint(src)
		if used <= 0 {
			return nil, false
		}
		src = src[used:]
	}

	return src, true
}

// Counts holds the string values at one path of a part, in order, with the rows that hold each.
type Counts struct {
	Values [][]byte
	Rows   []uint64
	// Held is the number of rows that hold a value.
	Held uint64
}

// Counts returns the rows of every value at a path that holds few strings and nothing else; other rows miss the path.
func (p *Part) Counts(pathID uint32) (*Counts, bool) {
	c, ok := p.counts[pathID]

	return c, ok
}

// readCounts reads the rows of the values of counted paths, which end a footer.
func (p *Part) readCounts(r *reader) bool {
	paths := r.uvarint()
	if r.bad || paths > uint64(len(p.paths)) {
		return false
	}
	for ; paths > 0; paths-- {
		id, values := r.uvarint(), r.uvarint()
		if r.bad || id >= uint64(len(p.paths)) || values == 0 || values > maxCounted {
			return false
		}
		c := &Counts{Values: make([][]byte, 0, values), Rows: make([]uint64, 0, values)}
		for ; values > 0; values-- {
			v, rows := r.bytes(r.uvarint()), r.uvarint()
			c.Values, c.Rows, c.Held = append(c.Values, v), append(c.Rows, rows), c.Held+rows
		}
		if r.bad || c.Held > p.Rows {
			return false
		}
		if p.counts == nil {
			p.counts = make(map[uint32]*Counts)
		}
		p.counts[uint32(id)] = c
	}

	return !r.bad
}

// Counted reports whether the column holds, with its dictionary, the
// number of rows of every entry.
func (c *ColumnRef) Counted() bool { return !c.bad && c.enc == encDict && c.flags&flagCounts != 0 }

// DecodeCounts fills dst with the dictionary of a counted column, without
// the codes of its rows, and appends to counts the number of rows that hold
// each entry.
func (b *Block) DecodeCounts(ref *ColumnRef, dst *vec.Column, counts []uint32) ([]uint32, error) {
	if !ref.Counted() {
		return counts, ErrCorrupt
	}
	chunk, err := b.headSpan(ref)
	if err != nil {
		return counts, err
	}
	if rest, ok := skipInlinePresence(ref, chunk); !ok {
		return counts, ErrCorrupt
	} else {
		chunk = rest
	}
	dst.Kind, dst.Rows, dst.Valid = ref.Kind, b.Rows, nil
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
	size, rest, err := b.readEntries(chunk, dst, ref.flags&flagPaged != 0, ref.flags&flagPageFilter != 0)
	if err != nil {
		return counts, err
	}
	total := uint64(0)
	for i := uint64(0); i < size; i++ {
		n, used := binary.Uvarint(rest)
		if used <= 0 || n > uint64(ref.Count) {
			return counts, ErrCorrupt
		}
		rest, total = rest[used:], total+n
		counts = append(counts, uint32(n))
	}
	if total != uint64(ref.Count) {
		return counts, ErrCorrupt
	}

	return counts, nil
}

func (b *Block) decodeDict(chunk []byte, count int, sparse bool, rows int, counted, paged, hasPageFilter bool, dst *vec.Column) error {
	size, rest, err := b.readEntries(chunk, dst, paged, hasPageFilter)
	if err != nil {
		return err
	}
	if counted {
		ok := false
		if rest, ok = skipCounts(rest, int(size)); !ok {
			return ErrCorrupt
		}
	}

	return b.readDictCodes(rest, size, count, sparse, rows, dst)
}

// readDictCodes fills the codes of dst from the codes section of a
// dictionary of size entries, which src starts with.
func (b *Block) readDictCodes(src []byte, size uint64, count int, sparse bool, rows int, dst *vec.Column) error {
	if len(src) == 0 {
		return ErrCorrupt
	}
	mode, codes := src[0], src[1:]
	width := uint(bits.Len64(size - 1))
	if mode == codesPacked && len(codes) != packedSize(count, width) || mode > codesRuns {
		return ErrCorrupt
	}
	if size <= 256 {
		dst.Codes8 = grow(dst.Codes8, rows)
		out := dst.Codes8
		if sparse {
			b.d.codes8 = grow(b.d.codes8, count)
			out = b.d.codes8
		}
		if !readCodes(out, codes, mode, width, int(size), unpack8) {
			return ErrCorrupt
		}
		if sparse {
			clear(dst.Codes8)
			spread(dst.Codes8, out, dst.Valid)
		}

		return nil
	}
	dst.Codes16 = grow(dst.Codes16, rows)
	out := dst.Codes16
	if sparse {
		b.d.codes16 = grow(b.d.codes16, count)
		out = b.d.codes16
	}
	if !readCodes(out, codes, mode, width, int(size), unpack16) {
		return ErrCorrupt
	}
	if sparse {
		clear(dst.Codes16)
		spread(dst.Codes16, out, dst.Valid)
	}

	return nil
}

// nextUvarintFast decodes an unsigned varint with inline 1-byte and 2-byte
// fast paths (covering codes and runs up to 16,383).
func nextUvarintFast(src []byte) (uint64, int) {
	if len(src) == 0 {
		return 0, 0
	}
	b0 := src[0]
	if b0 < 0x80 {
		return uint64(b0), 1
	}
	if len(src) > 1 {
		b1 := src[1]
		if b1 < 0x80 {
			return uint64(b0&0x7f) | uint64(b1)<<7, 2
		}
	}

	return binary.Uvarint(src)
}

// readCodes fills dst from a codes section and reports whether the section
// holds exactly len(dst) codes, all below size.
func readCodes[T uint8 | uint16](dst []T, src []byte, mode uint8, width uint, size int,
	unpack func(dst []T, src []byte, width uint, size int) bool) bool {
	if mode == codesPacked {
		return unpack(dst, src, width, size)
	}
	n := 0
	limit := uint64(size)
	for len(src) > 0 {
		code, a := nextUvarintFast(src)
		if a <= 0 {
			return false
		}
		run, c := nextUvarintFast(src[a:])
		if c <= 0 || code >= limit || run == 0 || run > uint64(len(dst)-n) {
			return false
		}
		src = src[a+c:]
		if run == 1 {
			dst[n] = T(code)
			n++

			continue
		}
		fill := dst[n : n+int(run)]
		tc := T(code)
		for i := range fill {
			fill[i] = tc
		}
		n += int(run)
	}

	return n == len(dst)
}

// reader consumes a byte slice and remembers whether it ran short.
type reader struct {
	buf []byte
	bad bool
}

func (r *reader) uvarint() uint64 {
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		r.bad = true
		r.buf = nil

		return 0
	}
	r.buf = r.buf[n:]

	return v
}

func (r *reader) bytes(n uint64) []byte {
	if n > uint64(len(r.buf)) {
		r.bad = true
		r.buf = nil

		return nil
	}
	out := r.buf[:n]
	r.buf = r.buf[n:]

	return out
}

func (r *reader) uint64() uint64 {
	if b := r.bytes(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}

	return 0
}

// FindEqual appends to dst the rows whose value of a string column equals
// want, read from the form the values are stored in; it reports false for a
// column stored in a form that has to be decoded to be searched.
func (b *Block) FindEqual(ref *ColumnRef, want []byte, dst []uint32) ([]uint32, bool, error) {
	if ref.bad {
		return dst, false, ErrCorrupt
	}
	if ref.Blob() {
		return dst, false, nil
	}
	if ref.Kind == vec.KindString && ref.enc == encShared {
		return b.findShared(ref, want, dst)
	}
	if ref.Kind == vec.KindString && ref.enc == encSharedResidual && b.part.incompatFlags&IncompatSharedResidual != 0 {
		return b.findSharedResidual(ref, want, dst)
	}
	if ref.Kind == vec.KindString && ref.enc == encTimed {
		return b.findTimed(ref, want, dst)
	}
	if ref.Kind == vec.KindString && ref.enc == encDict && ref.flags&flagPaged == 0 {
		return b.findDict(ref, want, dst)
	}
	if ref.Kind != vec.KindString || (ref.enc != encFlat && ref.enc != encDict) {
		return dst, false, nil
	}
	whole, err := b.span(ref.off, ref.length)
	if err != nil {
		return dst, false, err
	}
	b.ahead(ref)
	sparse := ref.flags&flagSparse != 0
	chunk, ok := skipInlinePresence(ref, whole)
	// The strings are the values, or the entries of their dictionary.
	texts := ref.Count
	if ok && ref.enc == encDict {
		entries, n := binary.Uvarint(chunk)
		if n <= 0 || entries < 2 || entries > maxDictSize {
			return dst, false, ErrCorrupt
		}
		chunk, texts = chunk[n:], int(entries)
	}
	lengths := chunk
	if ok {
		chunk, ok = skipInts(chunk, texts)
	}
	head, n := binary.Uvarint(chunk)
	if !ok || n <= 0 || head&3 != blobPacked {
		return dst, false, nil
	}
	size := head >> 2
	rawLen, m := binary.Uvarint(chunk[n:])
	if m <= 0 || size > uint64(len(chunk)-n-m) || rawLen > maxSectionSize {
		return dst, false, ErrCorrupt
	}
	if b.data != nil {
		if !b.checked(ref, whole) {
			return dst, false, ErrCorrupt
		}
	} else {
		whole, err = b.chunk(ref)
		if err != nil {
			return dst, false, err
		}
		// Re-slice relative to fresh whole in case RangeInvalidator retried.
		chunk, ok = skipInlinePresence(ref, whole)
		if ok && ref.enc == encDict {
			_, dn := binary.Uvarint(chunk)
			chunk = chunk[dn:]
		}
		lengths = chunk
		if ok {
			chunk, ok = skipInts(chunk, texts)
		}
		if !ok {
			return dst, false, ErrCorrupt
		}
	}
	body := chunk[n+m : n+m+int(size)]
	// The section leaves the empty strings out: of a dictionary, whose
	// entries are distinct and in byte order, only the first can be one.
	slotCount, _, slotOK := packedSlotCount(body, rawLen)
	if !slotOK || slotCount > texts {
		return dst, false, ErrCorrupt
	}
	empty := texts - slotCount
	from := len(dst)
	switch {
	case ref.enc == encDict && empty > 1:
		err = ErrCorrupt
	case ref.enc == encDict && len(want) == 0:
		if empty == 1 {
			dst = append(dst, 0)
		}
	case ref.enc == encDict:
		if dst, err = findPacked(dst, body, int(rawLen), want); err == nil && len(dst) > from {
			dst[from] += uint32(empty)
		}
	case empty == 0:
		dst, err = findPacked(dst, body, int(rawLen), want)
	default:
		if b.d.ints, _, err = readInts(b.d.ints, lengths, texts, b.d); err == nil {
			dst, err = findWithEmpty(dst, b.d.ints, body, int(rawLen), want)
		}
	}
	if err != nil || len(dst) == from {
		return dst[:from], err == nil, err
	}
	if ref.enc == encDict {
		entry, codes := dst[from], chunk[n+m+int(size):]
		if ref.flags&flagCounts != 0 {
			codes, ok = skipCounts(codes, texts)
		}
		if !ok {
			return dst[:from], false, ErrCorrupt
		}
		if dst, ok = b.findCode(dst[:from], codes, entry, texts, ref.Count); !ok {
			return dst[:from], false, ErrCorrupt
		}
	}
	if !sparse {
		return dst, true, nil
	}
	// The values found are numbered among the rows that hold one.
	if _, err := b.readColPresence(ref, whole, ref.Count, &b.present); err != nil {
		return dst[:from], false, err
	}
	rows := b.positions(b.present.Valid)
	for i, v := range dst[from:] {
		if int(v) >= len(rows) {
			return dst[:from], false, ErrCorrupt
		}
		dst[from+i] = rows[v]
	}

	return dst, true, nil
}

// findDict is FindEqual for a non-paged encDict string column: it reads only
// the dictionary head (using findPacked directly when the entries blob is
// blobPacked, or decoding and binary-searching sorted entries otherwise) and
// skips code reads completely when want is absent.
func (b *Block) findDict(ref *ColumnRef, want []byte, dst []uint32) ([]uint32, bool, error) {
	head, err := b.headSpan(ref)
	if err != nil {
		return dst, false, err
	}
	rest, ok := skipInlinePresence(ref, head)
	if !ok {
		return dst, false, ErrCorrupt
	}
	entries64, dn := binary.Uvarint(rest)
	if dn <= 0 || entries64 < 2 || entries64 > maxDictSize {
		return dst, false, ErrCorrupt
	}
	texts := int(entries64)
	afterInts, intsOK := skipInts(rest[dn:], texts)
	var (
		code  uint32
		found bool
	)
	if blobHead, bn := binary.Uvarint(afterInts); intsOK && bn > 0 && blobHead&3 == blobPacked {
		size := blobHead >> 2
		rawLen, m := binary.Uvarint(afterInts[bn:])
		if m <= 0 || size > uint64(len(afterInts)-bn-m) || rawLen > maxSectionSize {
			return dst, false, ErrCorrupt
		}
		tail := afterInts[bn+m+int(size):]
		if ref.flags&flagCounts != 0 {
			tail, ok = skipCounts(tail, texts)
		}
		if !ok || len(tail) != 0 {
			return dst, false, ErrCorrupt
		}
		body := afterInts[bn+m : bn+m+int(size)]
		slotCount, _, slotOK := packedSlotCount(body, rawLen)
		if !slotOK || slotCount > texts {
			return dst, false, ErrCorrupt
		}
		empty := texts - slotCount
		if empty > 1 {
			return dst, false, ErrCorrupt
		}
		if len(want) == 0 {
			if empty == 1 {
				code, found = 0, true
			}
		} else {
			var hitBuf [1]uint32
			hits, ferr := findPacked(hitBuf[:0], body, int(rawLen), want)
			if ferr != nil {
				return dst, false, ferr
			}
			if len(hits) > 0 {
				code, found = hits[0]+uint32(empty), true
			}
		}
	} else {
		b.present.Kind, b.present.Rows, b.present.Valid = ref.Kind, b.Rows, nil
		size, tail, rerr := b.readEntries(rest, &b.present, false, false)
		if rerr != nil || int(size) != texts {
			return dst, false, cmp.Or(rerr, ErrCorrupt)
		}
		if ref.flags&flagCounts != 0 {
			tail, ok = skipCounts(tail, texts)
		}
		if !ok || len(tail) != 0 {
			return dst, false, ErrCorrupt
		}
		var idx int
		idx, found = b.present.DictFind(want)
		code = uint32(idx)
	}
	if !found {
		return dst, true, nil
	}
	codes, err := b.codesSpan(ref)
	if err != nil {
		return dst, false, err
	}
	from := len(dst)
	dst, ok = b.findCode(dst, codes, code, texts, ref.Count)
	if !ok {
		return dst[:from], false, ErrCorrupt
	}
	if ref.flags&flagSparse == 0 || len(dst) == from {
		return dst, true, nil
	}
	if err := b.DecodePresence(ref, &b.present); err != nil {
		return dst[:from], false, err
	}
	rows := b.positions(b.present.Valid)
	for i, v := range dst[from:] {
		if int(v) >= len(rows) {
			return dst[:from], false, ErrCorrupt
		}
		dst[from+i] = rows[v]
	}

	return dst, true, nil
}

// findCode appends to dst the numbers of the values, count in all, whose
// code in the codes section src of a dictionary of size entries is code,
// and reports whether the section is sound.
func (b *Block) findCode(dst []uint32, src []byte, code uint32, size, count int) ([]uint32, bool) {
	if len(src) == 0 {
		return dst, false
	}
	mode, codes := src[0], src[1:]
	width := uint(bits.Len(uint(size - 1)))
	switch {
	case mode == codesRuns:
		start := len(dst)
		at := 0
		limit := uint64(size)
		want := uint64(code)
		for len(codes) > 0 {
			c, a := nextUvarintFast(codes)
			if a <= 0 {
				return dst[:start], false
			}
			run, r := nextUvarintFast(codes[a:])
			if r <= 0 || c >= limit || run == 0 || run > uint64(count-at) {
				return dst[:start], false
			}
			codes = codes[a+r:]
			if c == want {
				for i := at; i < at+int(run); i++ {
					dst = append(dst, uint32(i))
				}
			}
			at += int(run)
		}
		if at != count {
			return dst[:start], false
		}

		return dst, true
	case mode != codesPacked || len(codes) != packedSize(count, width):
		return dst, false
	case size <= 256:
		return findPacked8(dst, codes, count, width, size, code)
	default:
		return findPacked16(dst, codes, count, width, size, code)
	}
}
