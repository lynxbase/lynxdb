package lxidx

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// WriterOptions configures an immutable .lxidx sidecar build.
type WriterOptions struct {
	Source              SourceBinding
	VBlockRows          uint32  // default 16384; must be in [4096..65536] when set
	MaxOverheadRatio    float64 // default 0.055; hard cap relative to Source.Size
	DisableOverheadCap  bool    // disables MaxOverheadRatio enforcement when true
	IndexShareRatio     float64 // default 0.025; target WORD_DIRS+WORD_LISTS budget share
	FilterStripes       int     // default 128; power of two in [1..256]
	FilterGroupVBlocks  int     // default 128; max vblocks per filter group
	FilterGroupMaxBytes int64   // optional active filter-group key budget (bytes)
	SpillThresholdBytes int64   // when > 0, spill flushed Region 1 and word blobs beyond this RAM cap
	SpillDir            string  // optional directory for temporary spill files (default os.TempDir)
	ParquetFooterOff    uint64
	ParquetFooterLen    uint32
	IcebergSchemaID     int32 // -1 when absent (zero value treated as -1 unless HasIcebergSchemaID)
	HasIcebergSchemaID  bool
	NoNgramFilter       bool
	NoWordIndex         bool
	NoNumericFilter     bool
	NoCounts            bool
	NoTimeCounts        bool
	Budget              *mem.Budget
}

// VBlockColumn carries one indexed column's values or precomputed stats for a
// single virtual block. For string columns, callers may supply either flat
// (StringData, StringOffs) or Strings; StringRows maps dense value indices to
// sparse vblock-local row IDs when non-nil.
type VBlockColumn struct {
	ColID          uint32
	NullCount      uint32
	Strings        [][]byte
	StringData     []byte
	StringOffs     []uint32 // len = N+1 when present; value i is StringData[StringOffs[i]:StringOffs[i+1]]
	DictData       []byte   // optional dictionary string payload
	DictOffs       []uint32 // len = numDict+1 when dictionary-encoded
	DictCodes      []int32  // len = N non-null dictionary codes indexing DictData/DictOffs
	StringRows     []uint16 // optional sparse row IDs; nil means dense 0..N-1
	Ints           []int64
	Floats         []float64
	HasMinMaxInt   bool
	MinInt         int64
	MaxInt         int64
	HasMinMaxFloat bool
	MinFloat       float64
	MaxFloat       float64
	NoNaN          bool
	HasConst       bool
	ConstVal       []byte
}

func (c *VBlockColumn) stringCount() int {
	if len(c.StringOffs) >= 2 {
		return len(c.StringOffs) - 1
	}

	return len(c.Strings)
}

func (c *VBlockColumn) stringAt(i int) []byte {
	if len(c.StringOffs) >= 2 {
		return c.StringData[c.StringOffs[i]:c.StringOffs[i+1]]
	}

	return c.Strings[i]
}

// VBlockInput describes one virtual block within a single Parquet RowGroup.
type VBlockInput struct {
	RowGroupIdx   uint32
	RGRowOffset   uint32
	FileRowOffset uint64
	Rows          uint32
	Times         []int64 // optional per-row UTC nanosecond timestamps
	MinTime       int64   // used when Times is empty
	MaxTime       int64   // used when Times is empty
	Columns       []VBlockColumn
}

// WriteStats summarizes the emitted .lxidx file after Writer.Close succeeds.
type WriteStats struct {
	TotalBytes    int64
	Region1Bytes  int64
	Region2Bytes  int64
	Region3Bytes  int64
	HotcacheBytes int64
	HotcacheOff   uint64
	VBlocks       int
	FilterGroups  int
	WordIndexes   int
	OverheadRatio float64
}

type countTrack struct {
	off   bool
	bytes int
	held  uint64
	index map[string]int
	vals  [][]byte
	rows  []uint64
	arena []byte
}

func (ct *countTrack) disable() {
	ct.off = true
	if ct.index != nil {
		clear(ct.index)
	}
	clear(ct.vals)
	ct.vals = ct.vals[:0]
	ct.rows = ct.rows[:0]
	if cap(ct.arena) > part.MaxCountedBytes*2 {
		ct.arena = nil
	} else {
		ct.arena = ct.arena[:0]
	}
}

func (ct *countTrack) reset() {
	ct.off = false
	ct.bytes = 0
	ct.held = 0
	if ct.index != nil {
		clear(ct.index)
	}
	clear(ct.vals)
	ct.vals = ct.vals[:0]
	ct.rows = ct.rows[:0]
	if cap(ct.arena) > part.MaxCountedBytes*2 {
		ct.arena = nil
	} else {
		ct.arena = ct.arena[:0]
	}
}

type pendingFilterSpec struct {
	vblockIdx int
	colID     uint32
	kind      uint8
	flags     uint8
	keys      []uint64
	isNgram   bool
}

type stagedWordIndex struct {
	vblockIdx    int
	colStatIdx   int
	dirBytes     []byte
	listsBytes   []byte
	dirSpillOff  int64 // >= 0 when dirBytes lives in Writer.wordSpill
	dirLen       int
	listSpillOff int64 // >= 0 when listsBytes lives in Writer.wordSpill
	listLen      int
	words        int
}

// wordCollector accumulates folded token -> sorted row postings for one string
// column in a virtual block without map-per-token or slice-per-token allocations.
type wordCollector struct {
	slots            []wcSlot
	dirty            []uint32
	wordArena        []byte
	wordOffs         []uint32 // start offset in wordArena for word w
	wordLens         []uint8  // length in wordArena for word w
	wordCounts       []uint32 // posting count for word w
	wordLastRow      []int32  // last row added for word w (for intra-row dedup)
	pairs            []uint64 // packed (uint64(wordIdx) << 16) | uint64(row)
	postIDs          []uint32
	postOffs         []uint32
	postCursor       []uint32
	postings         []part.WordPosting
	foldBuf          []byte
	overflow         part.UnlistedSummary
	hasOverflow      bool
	overflowPrefixes []uint64
}

const asciiHighMask = 0x8080808080808080

type wcSlot struct {
	hash    uint64
	head    uint64 // first <=8 folded bytes (LE, zero-padded) for O(1) ASCII match
	wordIdx uint32 // 1-based; 0 = empty
	wordLen uint8
}

func headOfFolded(w []byte) uint64 {
	var b [8]byte
	copy(b[:], w)

	return binary.LittleEndian.Uint64(b[:])
}

func (wc *wordCollector) reset(estBytes int) {
	if len(wc.dirty)*8 < len(wc.slots) {
		for _, idx := range wc.dirty {
			wc.slots[idx] = wcSlot{}
		}
	} else {
		clear(wc.slots)
	}
	wc.dirty = wc.dirty[:0]
	wc.wordArena = wc.wordArena[:0]
	wc.wordOffs = wc.wordOffs[:0]
	wc.wordLens = wc.wordLens[:0]
	wc.wordCounts = wc.wordCounts[:0]
	wc.wordLastRow = wc.wordLastRow[:0]
	wc.pairs = wc.pairs[:0]
	if estPairs := estBytes / 6; cap(wc.pairs) < estPairs {
		wc.pairs = make([]uint64, 0, estPairs)
	}
	wc.overflow = part.UnlistedSummary{}
	wc.hasOverflow = false
	wc.overflowPrefixes = wc.overflowPrefixes[:0]
}

func (wc *wordCollector) grow() {
	old := wc.slots
	n := max(len(old)*2, 512)
	wc.slots = make([]wcSlot, n)
	wc.dirty = wc.dirty[:0]
	mask := uint64(n - 1)
	for _, sl := range old {
		if sl.wordIdx == 0 {
			continue
		}
		i := sl.hash & mask
		for wc.slots[i].wordIdx != 0 {
			i = (i + 1) & mask
		}
		wc.slots[i] = sl
		wc.dirty = append(wc.dirty, uint32(i))
	}
}

func (wc *wordCollector) addRowTokens(row uint16, text []byte, hashes []uint64, spans []uint32, ngrams *tokenfilter.NgramCollector) {
	if len(spans) != 2*len(hashes) {
		wc.overflow.AddAll()
		wc.hasOverflow = true
		if ngrams != nil {
			ngrams.AddText(text)
		}

		return
	}
	if len(hashes) == 0 {
		return
	}
	if len(wc.slots) == 0 {
		wc.grow()
	}
	slots := wc.slots
	mask := uint64(len(slots) - 1)
	for k, h := range hashes {
		from, to := spans[2*k], spans[2*k+1]
		n := to - from
		if n == 0 {
			continue
		}
		if h == 0 {
			h = 1
		}
		// Fast path: probe the primary slot directly using raw token bytes
		// before invoking AppendFolded (matches 99%+ of repeated ASCII tokens).
		i := h & mask
		var wordIdx uint32
		found := false
		for {
			sl := &slots[i]
			if sl.wordIdx == 0 {
				break
			}
			if sl.hash == h {
				// Fast 1-load check for ASCII tokens <= 8 bytes.
				if n <= 8 && int(from)+8 <= len(text) {
					v := binary.LittleEndian.Uint64(text[from:]) & (^uint64(0) >> (64 - 8*n))
					if v&asciiHighMask == 0 {
						if uint32(sl.wordLen) == n && tokenfilter.FoldASCII(v) == sl.head {
							wordIdx = sl.wordIdx - 1
							found = true

							break
						}
						i = (i + 1) & mask

						continue
					}
				}
				tok := text[from:to]
				if n <= 8 {
					if f, ok := tokenfilter.FoldedWord(tok); ok {
						if uint32(sl.wordLen) == n && f == sl.head {
							wordIdx = sl.wordIdx - 1
							found = true

							break
						}
						i = (i + 1) & mask

						continue
					}
				}
				wIdx := sl.wordIdx - 1
				off := wc.wordOffs[wIdx]
				word := wc.wordArena[off : off+uint32(sl.wordLen)]
				if bytes.Equal(tok, word) || tokenfilter.FoldsTo(tok, word) {
					wordIdx = wIdx
					found = true

					break
				}
			}
			i = (i + 1) & mask
		}
		if !found {
			tok := text[from:to]
			wc.foldBuf = tokenfilter.AppendFolded(wc.foldBuf[:0], tok)
			folded := wc.foldBuf
			if len(folded) == 0 {
				continue
			}
			if len(folded) > part.MaxWordBytes {
				wc.overflow.Add(folded)
				if len(folded) >= tokenfilter.MinPrefixLen {
					wc.overflowPrefixes = append(wc.overflowPrefixes, tokenfilter.PrefixHash(folded))
				}
				if ngrams != nil {
					ngrams.AddFoldedToken(folded)
				}
				wc.hasOverflow = true

				continue
			}
			if 2*(len(wc.wordOffs)+1) > len(slots) {
				wc.grow()
				slots = wc.slots
				mask = uint64(len(slots) - 1)
				i = h & mask
				for slots[i].wordIdx != 0 {
					i = (i + 1) & mask
				}
			}
			wIdx := uint32(len(wc.wordOffs))
			off := uint32(len(wc.wordArena))
			wc.wordArena = append(wc.wordArena, folded...)
			wc.wordOffs = append(wc.wordOffs, off)
			wc.wordLens = append(wc.wordLens, uint8(len(folded)))
			wc.wordCounts = append(wc.wordCounts, 0)
			wc.wordLastRow = append(wc.wordLastRow, -1)
			slots[i] = wcSlot{
				hash:    h,
				head:    headOfFolded(folded),
				wordIdx: wIdx + 1,
				wordLen: uint8(len(folded)),
			}
			wc.dirty = append(wc.dirty, uint32(i))
			wordIdx = wIdx
		}
		if wc.wordLastRow[wordIdx] == int32(row) {
			continue
		}
		wc.wordLastRow[wordIdx] = int32(row)
		wc.wordCounts[wordIdx]++
		wc.pairs = append(wc.pairs, uint64(wordIdx)<<16|uint64(row))
	}
}

func (wc *wordCollector) buildPostings() []part.WordPosting {
	nw := len(wc.wordOffs)
	if nw == 0 {
		return nil
	}
	if cap(wc.postOffs) < nw+1 {
		wc.postOffs = make([]uint32, nw+1)
	} else {
		wc.postOffs = wc.postOffs[:nw+1]
	}
	wc.postOffs[0] = 0
	for i := range nw {
		wc.postOffs[i+1] = wc.postOffs[i] + wc.wordCounts[i]
	}
	total := int(wc.postOffs[nw])
	if cap(wc.postIDs) < total {
		wc.postIDs = make([]uint32, total)
	} else {
		wc.postIDs = wc.postIDs[:total]
	}
	if cap(wc.postCursor) < nw {
		wc.postCursor = make([]uint32, nw)
	} else {
		wc.postCursor = wc.postCursor[:nw]
	}
	cursor := wc.postCursor
	copy(cursor, wc.postOffs[:nw])
	for _, pair := range wc.pairs {
		wIdx := uint32(pair >> 16)
		row := uint32(pair & 0xffff)
		wc.postIDs[cursor[wIdx]] = row
		cursor[wIdx]++
	}
	if cap(wc.postings) < nw {
		wc.postings = make([]part.WordPosting, nw)
	} else {
		wc.postings = wc.postings[:nw]
	}
	for i := range nw {
		off := wc.wordOffs[i]
		ln := uint32(wc.wordLens[i])
		ids := wc.postIDs[wc.postOffs[i]:wc.postOffs[i+1]]
		wc.postings[i] = part.WordPosting{
			Word: wc.wordArena[off : off+ln],
			IDs:  ids,
			Rows: uint32(len(ids)),
		}
	}

	return wc.postings
}

// registerDictEntry interns all folded tokens of one dictionary value into wc
// and appends their distinct wordIdx values to dst.
func (wc *wordCollector) registerDictEntry(
	text []byte,
	hashes []uint64,
	spans []uint32,
	ngrams *tokenfilter.NgramCollector,
	dst []uint32,
) []uint32 {
	if len(spans) != 2*len(hashes) {
		wc.overflow.AddAll()
		wc.hasOverflow = true
		if ngrams != nil {
			ngrams.AddText(text)
		}

		return dst
	}
	if len(hashes) == 0 {
		return dst
	}
	if len(wc.slots) == 0 {
		wc.grow()
	}
	slots := wc.slots
	mask := uint64(len(slots) - 1)
	for k, h := range hashes {
		from, to := spans[2*k], spans[2*k+1]
		n := to - from
		if n == 0 {
			continue
		}
		if h == 0 {
			h = 1
		}
		i := h & mask
		var wordIdx uint32
		found := false
		for {
			sl := &slots[i]
			if sl.wordIdx == 0 {
				break
			}
			if sl.hash == h {
				tok := text[from:to]
				wIdx := sl.wordIdx - 1
				off := wc.wordOffs[wIdx]
				word := wc.wordArena[off : off+uint32(sl.wordLen)]
				if bytes.Equal(tok, word) || tokenfilter.FoldsTo(tok, word) {
					wordIdx = wIdx
					found = true

					break
				}
			}
			i = (i + 1) & mask
		}
		if !found {
			tok := text[from:to]
			wc.foldBuf = tokenfilter.AppendFolded(wc.foldBuf[:0], tok)
			folded := wc.foldBuf
			if len(folded) == 0 {
				continue
			}
			if len(folded) > part.MaxWordBytes {
				wc.overflow.Add(folded)
				if len(folded) >= tokenfilter.MinPrefixLen {
					wc.overflowPrefixes = append(wc.overflowPrefixes, tokenfilter.PrefixHash(folded))
				}
				if ngrams != nil {
					ngrams.AddFoldedToken(folded)
				}
				wc.hasOverflow = true

				continue
			}
			if 2*(len(wc.wordOffs)+1) > len(slots) {
				wc.grow()
				slots = wc.slots
				mask = uint64(len(slots) - 1)
				i = h & mask
				for slots[i].wordIdx != 0 {
					i = (i + 1) & mask
				}
			}
			wIdx := uint32(len(wc.wordOffs))
			off := uint32(len(wc.wordArena))
			wc.wordArena = append(wc.wordArena, folded...)
			wc.wordOffs = append(wc.wordOffs, off)
			wc.wordLens = append(wc.wordLens, uint8(len(folded)))
			wc.wordCounts = append(wc.wordCounts, 0)
			wc.wordLastRow = append(wc.wordLastRow, -1)
			slots[i] = wcSlot{
				hash:    h,
				head:    headOfFolded(folded),
				wordIdx: wIdx + 1,
				wordLen: uint8(len(folded)),
			}
			wc.dirty = append(wc.dirty, uint32(i))
			wordIdx = wIdx
		}
		dst = append(dst, wordIdx)
	}

	return dst
}

// Writer builds an immutable LXIX v1 (.lxidx) sidecar file and writes it to w
// on Close while enforcing WriterOptions.MaxOverheadRatio and mem.Budget.
type Writer struct {
	w      io.Writer
	opts   WriterOptions
	cols   []ColumnDesc
	acct   mem.Account
	closed bool
	stats  WriteStats

	// Geometry tracking.
	totalRows    uint64
	lastRG       uint32
	rgRowCursor  uint32
	hasVBlocks   bool
	maxRGSeen    uint32
	headerFlags  uint32
	maxBytes     int64 // 0 if uncapped
	wordShareCap int64 // 0 if uncapped

	// Accumulated metadata.
	vblocks       []VBlockEntry
	colStats      []VBlockColStat
	constArena    []byte
	counts        []countTrack
	timeCountsBuf []byte
	timeScratch   part.TimeCountScratch
	numRangesBuf  []byte
	pageDirs      []PageDirEntry

	// Region 1 (FILTER_GROUPS) staging.
	region1Buf         []byte
	region1Spill       *os.File
	region1SpillPath   string
	region1Spilled     int64
	filterEntries      []byte
	filterGroups       []FilterGroupEntry
	pendingFilters     []pendingFilterSpec
	pendingFilterBytes int64
	pendingVBStart     int
	pendingVBCount     int
	droppedNgrams      bool

	// Region 2 & 3 (WORD_DIRS / WORD_LISTS) staging.
	stagedWords    []stagedWordIndex
	stagedWordCost int64
	stagedWordRAM  int64
	wordSpill      *os.File
	wordSpillPath  string
	wordSpillSize  int64
	rgRAMBytes     int64 // transient per-RowGroup staging bytes held by active RowGroupWriter

	// Reusable per-vblock scratch.
	tfScratch     tokenfilter.Scratch
	fgScratch     part.FilterGroupScratch
	wiScratch     part.WordIndexScratch
	ownToks       tokenfilter.Set
	sharedToks    tokenfilter.Set
	numToks       tokenfilter.Set
	colNums       tokenfilter.Set
	ownNgrams     tokenfilter.NgramCollector
	sharedNgrams  tokenfilter.NgramCollector
	hashBuf       []uint64
	spanBuf       []uint32
	blockRanges   [][2]uint64
	wc            wordCollector
	dictCountsBuf []uint32
	dictWordStart []uint32
	dictWordEnd   []uint32
	dictWordIDs   []uint32
	colSeen       []uint32
	colSeenGen    uint32
}

func normalizeWriterOptions(w io.Writer, opts WriterOptions) (WriterOptions, int64, int64, error) {
	if w == nil {
		return opts, 0, 0, fmt.Errorf("%w: nil writer", ErrInvalidConfig)
	}
	if opts.Source.Size < 0 {
		return opts, 0, 0, fmt.Errorf("%w: negative source size", ErrInvalidConfig)
	}
	if opts.VBlockRows == 0 {
		opts.VBlockRows = DefaultVBlockRows
	} else if opts.VBlockRows < MinVBlockRows || opts.VBlockRows > MaxVBlockRows {
		return opts, 0, 0, fmt.Errorf("%w: vblock rows %d out of [%d..%d]", ErrInvalidConfig, opts.VBlockRows, MinVBlockRows, MaxVBlockRows)
	}
	if opts.MaxOverheadRatio < 0 {
		return opts, 0, 0, fmt.Errorf("%w: negative MaxOverheadRatio", ErrInvalidConfig)
	}
	if opts.MaxOverheadRatio == 0 {
		opts.MaxOverheadRatio = DefaultMaxOverheadRatio
	}
	if opts.IndexShareRatio < 0 {
		return opts, 0, 0, fmt.Errorf("%w: negative IndexShareRatio", ErrInvalidConfig)
	}
	if opts.IndexShareRatio == 0 {
		opts.IndexShareRatio = DefaultIndexShareRatio
	}
	if !opts.DisableOverheadCap && opts.IndexShareRatio > opts.MaxOverheadRatio {
		opts.IndexShareRatio = opts.MaxOverheadRatio
	}
	if opts.FilterStripes == 0 {
		opts.FilterStripes = part.DefaultFilterStripes
	}
	if opts.FilterStripes <= 0 || opts.FilterStripes > part.MaxFilterStripes || opts.FilterStripes&(opts.FilterStripes-1) != 0 {
		return opts, 0, 0, fmt.Errorf("%w: FilterStripes must be power of two in [1..%d]", ErrInvalidConfig, part.MaxFilterStripes)
	}
	if opts.FilterGroupVBlocks <= 0 {
		opts.FilterGroupVBlocks = part.DefaultFilterGroupBlocks
	}
	if !opts.HasIcebergSchemaID && opts.IcebergSchemaID == 0 {
		opts.IcebergSchemaID = -1
	}

	var maxBytes int64
	var wordCap int64
	if !opts.DisableOverheadCap && opts.Source.Size > 0 {
		maxBytes = int64(math.Floor(float64(opts.Source.Size) * opts.MaxOverheadRatio))
		wordCap = int64(math.Floor(float64(opts.Source.Size) * opts.IndexShareRatio))
	}

	return opts, maxBytes, wordCap, nil
}

// NewWriter constructs a streaming .lxidx sidecar writer targeting w.
func NewWriter(w io.Writer, cols []ColumnDesc, opts WriterOptions) (*Writer, error) {
	wr := &Writer{}
	if err := wr.Reset(w, cols, opts); err != nil {
		return nil, err
	}

	return wr, nil
}

// Reset reinitializes w for a new .lxidx build while retaining internal
// scratch buffers (wordCollector, NgramCollector, WordIndexScratch, and
// FilterGroupScratch) to eliminate per-file allocation churn in worker pools.
func (w *Writer) Reset(out io.Writer, cols []ColumnDesc, opts WriterOptions) error {
	normOpts, maxBytes, wordCap, err := normalizeWriterOptions(out, opts)
	if err != nil {
		return err
	}
	w.closeRegion1Spill()
	w.closeWordSpill()
	w.acct.ReleaseAll()

	w.w = out
	w.opts = normOpts
	w.closed = false
	w.stats = WriteStats{}
	w.acct = mem.NewAccount(normOpts.Budget, "lxidx.writer")

	if cap(w.cols) < len(cols) {
		w.cols = make([]ColumnDesc, len(cols))
	} else {
		w.cols = w.cols[:len(cols)]
	}
	copy(w.cols, cols)

	w.totalRows = 0
	w.lastRG = 0
	w.rgRowCursor = 0
	w.hasVBlocks = false
	w.maxRGSeen = 0
	w.headerFlags = 0
	w.maxBytes = maxBytes
	w.wordShareCap = wordCap

	w.vblocks = w.vblocks[:0]
	clear(w.colStats)
	w.colStats = w.colStats[:0]
	if cap(w.constArena) > 2<<20 {
		w.constArena = nil
	} else {
		w.constArena = w.constArena[:0]
	}
	if cap(w.counts) < len(cols) {
		w.counts = make([]countTrack, len(cols))
	} else {
		oldLen := len(w.counts)
		w.counts = w.counts[:len(cols)]
		for i := range w.counts {
			w.counts[i].reset()
		}
		if oldLen > len(cols) {
			unused := w.counts[len(cols):oldLen]
			for i := range unused {
				unused[i] = countTrack{}
			}
		}
	}
	w.timeCountsBuf = w.timeCountsBuf[:0]
	w.numRangesBuf = w.numRangesBuf[:0]
	clear(w.pageDirs)
	w.pageDirs = w.pageDirs[:0]

	if cap(w.region1Buf) > 2<<20 {
		w.region1Buf = nil
	} else {
		w.region1Buf = w.region1Buf[:0]
	}
	w.filterEntries = w.filterEntries[:0]
	w.filterGroups = w.filterGroups[:0]
	clear(w.pendingFilters)
	w.pendingFilters = w.pendingFilters[:0]
	w.pendingFilterBytes = 0
	w.pendingVBStart = 0
	w.pendingVBCount = 0
	w.droppedNgrams = false

	clear(w.stagedWords)
	w.stagedWords = w.stagedWords[:0]
	w.stagedWordCost = 0
	w.stagedWordRAM = 0
	w.rgRAMBytes = 0

	if cap(w.colSeen) < len(cols) {
		w.colSeen = make([]uint32, len(cols))
		w.colSeenGen = 0
	} else {
		w.colSeen = w.colSeen[:len(cols)]
		clear(w.colSeen)
		w.colSeenGen = 0
	}

	return nil
}

// AddPageDir registers a synthesized Parquet PageDir entry for one (RowGroupIdx, LeafColIdx).
func (w *Writer) AddPageDir(entry PageDirEntry) error {
	if w.closed {
		return fmt.Errorf("%w: writer closed", ErrInvalidConfig)
	}
	if entry.PageVersion != 1 && entry.PageVersion != 2 {
		return fmt.Errorf("%w: invalid page version %d", ErrInvalidConfig, entry.PageVersion)
	}
	cp := entry
	cp.Pages = slices.Clone(entry.Pages)
	if err := w.acct.Add(int64(len(cp.Pages))*24 + 48); err != nil {
		return err
	}
	w.pageDirs = append(w.pageDirs, cp)
	w.headerFlags |= FlagHasPageDir

	return nil
}

// AddVBlock indexes one virtual block belonging strictly to one Parquet RowGroup.
func (w *Writer) AddVBlock(in VBlockInput) error {
	if w.closed {
		return fmt.Errorf("%w: writer closed", ErrInvalidConfig)
	}
	if in.Rows == 0 || in.Rows > MaxVBlockRows {
		return fmt.Errorf("%w: vblock rows %d out of [1..%d]", ErrInvalidConfig, in.Rows, MaxVBlockRows)
	}
	if len(in.Times) > 0 && len(in.Times) != int(in.Rows) {
		return fmt.Errorf("%w: len(Times)=%d != Rows=%d", ErrInvalidConfig, len(in.Times), in.Rows)
	}
	// Enforce hard geometry invariants: no RowGroup straddling and exact 1:1 row ordinals.
	if !w.hasVBlocks {
		if in.FileRowOffset != 0 || in.RGRowOffset != 0 {
			return fmt.Errorf("%w: first vblock must start at FileRowOffset=0, RGRowOffset=0", ErrInvalidConfig)
		}
		w.hasVBlocks = true
		w.lastRG = in.RowGroupIdx
		w.rgRowCursor = in.Rows
		w.maxRGSeen = in.RowGroupIdx
	} else {
		if in.FileRowOffset != w.totalRows {
			return fmt.Errorf("%w: non-contiguous FileRowOffset got %d want %d", ErrInvalidConfig, in.FileRowOffset, w.totalRows)
		}
		if in.RowGroupIdx < w.lastRG {
			return fmt.Errorf("%w: RowGroupIdx went backwards (%d < %d)", ErrInvalidConfig, in.RowGroupIdx, w.lastRG)
		}
		if in.RowGroupIdx == w.lastRG {
			if in.RGRowOffset != w.rgRowCursor {
				return fmt.Errorf("%w: non-contiguous RGRowOffset got %d want %d", ErrInvalidConfig, in.RGRowOffset, w.rgRowCursor)
			}
			w.rgRowCursor += in.Rows
		} else {
			if in.RGRowOffset != 0 {
				return fmt.Errorf("%w: new RowGroup %d must start at RGRowOffset=0, got %d", ErrInvalidConfig, in.RowGroupIdx, in.RGRowOffset)
			}
			w.lastRG = in.RowGroupIdx
			w.rgRowCursor = in.Rows
			if in.RowGroupIdx > w.maxRGSeen {
				w.maxRGSeen = in.RowGroupIdx
			}
		}
	}
	w.totalRows += uint64(in.Rows)

	vbIdx := len(w.vblocks)
	minT, maxT := in.MinTime, in.MaxTime
	if len(in.Times) > 0 {
		minT, maxT = in.Times[0], in.Times[0]
		for _, t := range in.Times[1:] {
			if t < minT {
				minT = t
			}
			if t > maxT {
				maxT = t
			}
		}
	}

	// TimeCounts per vblock.
	if !w.opts.NoTimeCounts && len(in.Times) > 0 {
		var rec []byte
		rec = part.EncodeTimeCounts(rec, in.Times, minT, maxT, &w.timeScratch)
		w.timeCountsBuf = binary.AppendUvarint(w.timeCountsBuf, uint64(len(rec)))
		w.timeCountsBuf = append(w.timeCountsBuf, rec...)
		if len(rec) > 0 {
			w.headerFlags |= FlagHasTimeCounts
		}
	} else {
		w.timeCountsBuf = binary.AppendUvarint(w.timeCountsBuf, 0)
	}

	// Reset per-vblock collectors.
	w.sharedToks.Reset()
	w.numToks.Reset()
	w.sharedNgrams.Reset(part.MaxColumnNgrams)
	w.blockRanges = w.blockRanges[:0]

	w.colSeenGen++
	colStatsStart := uint32(len(w.colStats))
	var ownNgramSpecs []pendingFilterSpec
	var ownStringSpecs []pendingFilterSpec

	// Sort incoming columns by ColID so VBlockColStat slices are strictly ascending by ColID.
	colOrder := make([]int, len(in.Columns))
	for i := range in.Columns {
		colOrder[i] = i
	}
	if len(in.Columns) > 1 {
		slices.SortFunc(colOrder, func(a, b int) int {
			return cmp.Compare(in.Columns[a].ColID, in.Columns[b].ColID)
		})
	}

	for _, ci := range colOrder {
		vc := &in.Columns[ci]
		if int(vc.ColID) >= len(w.cols) {
			return fmt.Errorf("%w: unknown ColID %d", ErrInvalidConfig, vc.ColID)
		}
		if w.colSeen[vc.ColID] == w.colSeenGen {
			return fmt.Errorf("%w: duplicate ColID %d in vblock %d", ErrInvalidConfig, vc.ColID, vbIdx)
		}
		w.colSeen[vc.ColID] = w.colSeenGen

		desc := &w.cols[vc.ColID]
		st := VBlockColStat{
			ColID:     vc.ColID,
			NullCount: vc.NullCount,
		}
		if vc.HasConst {
			st.Flags |= StatHasConst
			off := len(w.constArena)
			w.constArena = append(w.constArena, vc.ConstVal...)
			st.ConstVal = w.constArena[off:]
		}

		switch desc.Kind {
		case vec.KindString:
			if err := w.indexStringCol(vbIdx, desc, vc, &st, in.Rows, &ownStringSpecs, &ownNgramSpecs); err != nil {
				return err
			}
		case vec.KindInt:
			w.indexIntCol(desc, vc, &st)
		case vec.KindFloat:
			w.indexFloatCol(desc, vc, &st)
		default:
			if vc.HasMinMaxInt {
				st.Flags |= StatHasMinMaxInt
				st.MinInt, st.MaxInt = vc.MinInt, vc.MaxInt
			}
			if vc.HasMinMaxFloat {
				st.Flags |= StatHasMinMaxFloat
				st.MinFloat, st.MaxFloat = vc.MinFloat, vc.MaxFloat
				if vc.NoNaN {
					st.Flags |= StatNoNaN
				}
			}
		}
		w.colStats = append(w.colStats, st)
	}

	// Merge and encode per-vblock fallback numeric ranges.
	w.blockRanges = part.MergeNumRanges(w.blockRanges)
	w.numRangesBuf = part.EncodeNumRanges(w.numRangesBuf, w.blockRanges)

	// Emit this vblock's filter specs in canonical LynxDB order:
	// 1. own string token+prefix filters
	// 2. shared string token+prefix filter
	// 3. numeric filter
	// 4. own n-gram / char-only filters
	// 5. shared n-gram / char-only filter
	for i := range ownStringSpecs {
		w.appendPendingFilter(ownStringSpecs[i])
	}
	if sharedKeys := w.sharedToks.Keys(); len(sharedKeys) > 0 {
		w.appendPendingFilter(pendingFilterSpec{
			vblockIdx: vbIdx,
			colID:     part.NoPath,
			kind:      0,
			flags:     part.FilterPrefix4,
			keys:      slices.Clone(sharedKeys),
		})
	}
	if numKeys := w.numToks.Keys(); len(numKeys) > 0 {
		w.headerFlags |= FlagHasNumericFilters
		w.appendPendingFilter(pendingFilterSpec{
			vblockIdx: vbIdx,
			colID:     part.NoPath,
			kind:      uint8(vec.KindInt),
			flags:     0,
			keys:      slices.Clone(numKeys),
		})
	}
	if !w.opts.NoNgramFilter && !w.droppedNgrams {
		for i := range ownNgramSpecs {
			w.appendPendingFilter(ownNgramSpecs[i])
		}
		if w.sharedNgrams.Overflowed() {
			ck := w.sharedNgrams.Chars().AppendHashes(nil)
			if len(ck) > 0 {
				w.headerFlags |= FlagHasNgramFilters
				w.appendPendingFilter(pendingFilterSpec{
					vblockIdx: vbIdx,
					colID:     part.NoPath,
					kind:      0,
					flags:     part.FilterNgram | part.FilterCharsOnly,
					keys:      ck,
					isNgram:   true,
				})
			}
		} else if nk := w.sharedNgrams.Keys(); len(nk) > 0 {
			w.headerFlags |= FlagHasNgramFilters
			w.appendPendingFilter(pendingFilterSpec{
				vblockIdx: vbIdx,
				colID:     part.NoPath,
				kind:      0,
				flags:     part.FilterNgram,
				keys:      slices.Clone(nk),
				isNgram:   true,
			})
		}
	}

	w.vblocks = append(w.vblocks, VBlockEntry{
		RowGroupIdx:     in.RowGroupIdx,
		RGRowOffset:     in.RGRowOffset,
		FileRowOffset:   in.FileRowOffset,
		Rows:            in.Rows,
		MinTime:         minT,
		MaxTime:         maxT,
		FilterGroupIdx:  NoGroupIdx,
		WordDirGroupIdx: NoGroupIdx,
		FirstFilterIdx:  0,
		ColStatsOff:     colStatsStart,
	})
	if w.pendingVBCount == 0 {
		w.pendingVBStart = vbIdx
	}
	w.pendingVBCount++

	if w.shouldFlushFilterGroup() {
		if err := w.flushFilterGroup(); err != nil {
			return err
		}
	}

	return w.updateMemAccount()
}

func (w *Writer) indexStringCol(
	vbIdx int,
	desc *ColumnDesc,
	vc *VBlockColumn,
	st *VBlockColStat,
	vbRows uint32,
	ownStringSpecs *[]pendingFilterSpec,
	ownNgramSpecs *[]pendingFilterSpec,
) error {
	n := vc.stringCount()
	if n == 0 {
		return nil
	}
	if len(vc.StringRows) > 0 && len(vc.StringRows) != n {
		return fmt.Errorf("%w: len(StringRows)=%d != string count %d", ErrInvalidConfig, len(vc.StringRows), n)
	}

	// Check total string payload bytes and constant value detection.
	totalBytes := 0
	allSame := !vc.HasConst
	firstVal := vc.stringAt(0)
	for i := range n {
		s := vc.stringAt(i)
		totalBytes += len(s)
		if allSame && i > 0 && !bytes.Equal(s, firstVal) {
			allSame = false
		}
	}
	if allSame && vc.NullCount == 0 && n == int(vbRows) {
		st.Flags |= StatHasConst
		off := len(w.constArena)
		w.constArena = append(w.constArena, firstVal...)
		st.ConstVal = w.constArena[off:]
	}

	// File-level low-cardinality string counts (maxCounted=256, maxCountedBytes=64 KiB).
	if !w.opts.NoCounts {
		ct := &w.counts[vc.ColID]
		if !ct.off {
			if allSame {
				w.addCount(ct, firstVal, uint64(n))
			} else {
				for i := range n {
					if ct.off {
						break
					}
					w.addCount(ct, vc.stringAt(i), 1)
				}
			}
		}
	}

	if desc.NoWords {
		return nil
	}

	isOwn := totalBytes >= part.FilterColumnBytes
	wantNgrams := !w.opts.NoNgramFilter && !w.droppedNgrams
	wantWords := !w.opts.NoWordIndex && isOwn && (w.wordShareCap == 0 || w.stagedWordCost < w.wordShareCap)

	if isOwn {
		w.ownToks.Reset()
		if wantNgrams {
			w.ownNgrams.Reset(part.MaxColumnNgrams)
		}
		if wantWords {
			w.wc.reset(totalBytes)
		}
		for i := range n {
			v := vc.stringAt(i)
			if len(v) == 0 {
				continue
			}
			row := uint16(i)
			if len(vc.StringRows) > 0 {
				row = vc.StringRows[i]
				if uint32(row) >= vbRows {
					return fmt.Errorf("%w: StringRows[%d]=%d >= vblock rows %d", ErrInvalidConfig, i, row, vbRows)
				}
			}
			if wantWords {
				w.hashBuf, w.spanBuf = tokenfilter.AppendHashesSpans(w.hashBuf[:0], w.spanBuf[:0], v)
				var ng *tokenfilter.NgramCollector
				if wantNgrams {
					ng = &w.ownNgrams
				}
				w.wc.addRowTokens(row, v, w.hashBuf, w.spanBuf, ng)
				w.ownToks.Add(w.hashBuf)
				if len(w.spanBuf) != 2*len(w.hashBuf) {
					w.hashBuf = tokenfilter.AppendHashesWithPrefixes(w.hashBuf[:0], v)
					w.ownToks.Add(w.hashBuf)
				}
			} else {
				w.hashBuf = tokenfilter.AppendHashesWithPrefixes(w.hashBuf[:0], v)
				w.ownToks.Add(w.hashBuf)
				if wantNgrams {
					w.ownNgrams.AddText(v)
				}
			}
		}
		if wantWords {
			// Add 4-byte prefix hashes and 4-grams once per distinct folded word
			// (O(distinct) instead of O(total tokens)).
			for i := range w.wc.wordOffs {
				ln := int(w.wc.wordLens[i])
				off := w.wc.wordOffs[i]
				word := w.wc.wordArena[off : off+uint32(ln)]
				if ln >= tokenfilter.MinPrefixLen {
					w.ownToks.AddOne(tokenfilter.PrefixHash(word))
				}
				if wantNgrams {
					w.ownNgrams.AddFoldedToken(word)
				}
			}
			w.ownToks.Add(w.wc.overflowPrefixes)
		}
		if keys := w.ownToks.Keys(); len(keys) > 0 {
			*ownStringSpecs = append(*ownStringSpecs, pendingFilterSpec{
				vblockIdx: vbIdx,
				colID:     vc.ColID,
				kind:      uint8(vec.KindString),
				flags:     part.FilterPrefix4,
				keys:      slices.Clone(keys),
			})
		}
		if wantNgrams {
			if w.ownNgrams.Overflowed() {
				ck := w.ownNgrams.Chars().AppendHashes(nil)
				if len(ck) > 0 {
					w.headerFlags |= FlagHasNgramFilters
					*ownNgramSpecs = append(*ownNgramSpecs, pendingFilterSpec{
						vblockIdx: vbIdx,
						colID:     vc.ColID,
						kind:      uint8(vec.KindString),
						flags:     part.FilterNgram | part.FilterCharsOnly,
						keys:      ck,
						isNgram:   true,
					})
				}
			} else if nk := w.ownNgrams.Keys(); len(nk) > 0 {
				w.headerFlags |= FlagHasNgramFilters
				*ownNgramSpecs = append(*ownNgramSpecs, pendingFilterSpec{
					vblockIdx: vbIdx,
					colID:     vc.ColID,
					kind:      uint8(vec.KindString),
					flags:     part.FilterNgram,
					keys:      slices.Clone(nk),
					isNgram:   true,
				})
			}
		}
		if wantWords {
			postings := w.wc.buildPostings()
			if len(postings) > 0 {
				// Per-column word budget: ~1/16 of raw string bytes (matching LXPT indexShare=16),
				// bounded by remaining IndexShareRatio headroom.
				colBudget := max(totalBytes/16, 1024)
				if w.wordShareCap > 0 {
					rem := int(w.wordShareCap - w.stagedWordCost)
					if rem <= 0 {
						colBudget = 0
					} else if colBudget > rem {
						colBudget = rem
					}
				}
				if colBudget > 0 {
					lists, dir, kept, _, err := part.EncodeWordIndexBudgeted(nil, nil, part.WordIndexBudgetInput{
						Universe:    int(vbRows),
						Postings:    postings,
						Overflow:    w.wc.overflow,
						HasOverflow: w.wc.hasOverflow,
						Budget:      colBudget,
						TryGroups:   true,
					}, &w.wiScratch)
					if err != nil {
						return err
					}
					if kept > 0 {
						sw, err := w.makeStagedWord(vbIdx, len(w.colStats), dir, lists, kept)
						if err != nil {
							return err
						}
						w.stagedWords = append(w.stagedWords, sw)
					}
				}
			}
		}

		return nil
	}

	// Small string column (< FilterColumnBytes): fold into shared string filter + shared n-grams.
	for i := range n {
		v := vc.stringAt(i)
		if len(v) == 0 {
			continue
		}
		w.hashBuf = tokenfilter.AppendHashesWithPrefixes(w.hashBuf[:0], v)
		w.sharedToks.Add(w.hashBuf)
		if wantNgrams {
			w.sharedNgrams.AddText(v)
		}
	}

	return nil
}

func (w *Writer) addCount(ct *countTrack, val []byte, rows uint64) {
	if ct.off {
		return
	}
	at, ok := ct.index[string(val)]
	if !ok {
		if ct.bytes += len(val); len(ct.rows) == part.MaxCounted || ct.bytes > part.MaxCountedBytes {
			ct.disable()

			return
		}
		if ct.index == nil {
			ct.index = make(map[string]int, 16)
		}
		if ct.arena == nil && len(val) <= 256 {
			ct.arena = make([]byte, 0, 256)
		}
		at = len(ct.rows)
		off := len(ct.arena)
		ct.arena = append(ct.arena, val...)
		cp := ct.arena[off:len(ct.arena):len(ct.arena)]
		ct.index[string(cp)] = at
		ct.vals = append(ct.vals, cp)
		ct.rows = append(ct.rows, 0)
	}
	ct.rows[at] += rows
	ct.held += rows
}

func (w *Writer) indexIntCol(desc *ColumnDesc, vc *VBlockColumn, st *VBlockColStat) {
	if len(vc.Ints) > 0 {
		minI, maxI := vc.Ints[0], vc.Ints[0]
		for _, v := range vc.Ints[1:] {
			if v < minI {
				minI = v
			}
			if v > maxI {
				maxI = v
			}
		}
		st.Flags |= StatHasMinMaxInt
		st.MinInt, st.MaxInt = minI, maxI
	} else if vc.HasMinMaxInt {
		st.Flags |= StatHasMinMaxInt
		st.MinInt, st.MaxInt = vc.MinInt, vc.MaxInt
	}
	if w.opts.NoNumericFilter || desc.NoWords || len(vc.Ints) == 0 {
		return
	}
	lo, hi, ok := part.IntAbsSpan(st.MinInt, st.MaxInt)
	if !ok {
		return
	}
	// Monotonic timestamps or dense spans use NumRanges instead of filter space.
	if desc.Path == part.TimePath && len(vc.Ints) >= 64 && (lo >= 1_000_000_000 || hi-lo <= 4*uint64(len(vc.Ints))) {
		w.blockRanges = append(w.blockRanges, [2]uint64{lo, hi})

		return
	}
	if st.MinInt == st.MaxInt {
		if len(w.numToks.Keys()) < part.MaxNumFilterTokens {
			w.numToks.AddOne(tokenfilter.NumberHash(lo))
		} else {
			w.blockRanges = append(w.blockRanges, [2]uint64{lo, hi})
		}

		return
	}
	budget := part.MaxNumFilterTokens - len(w.numToks.Keys())
	if budget <= 0 {
		w.blockRanges = append(w.blockRanges, [2]uint64{lo, hi})

		return
	}
	w.colNums.Reset()
	for _, v := range vc.Ints {
		a := part.AbsInt64(v)
		if a > part.MaxSearchNumber {
			continue
		}
		w.colNums.AddOne(tokenfilter.NumberHash(a))
		if len(w.colNums.Keys()) > budget {
			w.blockRanges = append(w.blockRanges, [2]uint64{lo, hi})

			return
		}
	}
	keys := w.colNums.Keys()
	if len(keys) >= part.DenseRangeMin && hi-lo < 2*uint64(len(keys)) {
		w.blockRanges = append(w.blockRanges, [2]uint64{lo, hi})

		return
	}
	w.numToks.Add(keys)
}

func (w *Writer) indexFloatCol(desc *ColumnDesc, vc *VBlockColumn, st *VBlockColStat) {
	if len(vc.Floats) > 0 {
		hasFinite := false
		noNaN := true
		var minF, maxF float64
		for _, v := range vc.Floats {
			if math.IsNaN(v) {
				noNaN = false

				continue
			}
			if !hasFinite {
				minF, maxF = v, v
				hasFinite = true
			} else {
				if v < minF {
					minF = v
				}
				if v > maxF {
					maxF = v
				}
			}
		}
		if hasFinite {
			st.Flags |= StatHasMinMaxFloat
			st.MinFloat, st.MaxFloat = minF, maxF
			if noNaN {
				st.Flags |= StatNoNaN
			}
		}
	} else if vc.HasMinMaxFloat {
		st.Flags |= StatHasMinMaxFloat
		st.MinFloat, st.MaxFloat = vc.MinFloat, vc.MaxFloat
		if vc.NoNaN {
			st.Flags |= StatNoNaN
		}
	}
	if w.opts.NoNumericFilter || desc.NoWords || len(vc.Floats) == 0 || st.Flags&StatHasMinMaxFloat == 0 {
		return
	}
	lo, hi, ok := part.FloatAbsSpan(st.MinFloat, st.MaxFloat)
	if !ok {
		return
	}
	budget := part.MaxNumFilterTokens - len(w.numToks.Keys())
	if budget <= 0 {
		w.blockRanges = append(w.blockRanges, [2]uint64{lo, hi})

		return
	}
	w.colNums.Reset()
	for _, v := range vc.Floats {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		a := math.Abs(v)
		if a > part.MaxFloatSearchNumber {
			continue
		}
		w.colNums.AddOne(tokenfilter.NumberHash(uint64(math.Trunc(a))))
		if len(w.colNums.Keys()) > budget {
			w.blockRanges = append(w.blockRanges, [2]uint64{lo, hi})

			return
		}
	}
	keys := w.colNums.Keys()
	if len(keys) >= part.DenseRangeMin && hi-lo < 2*uint64(len(keys)) {
		w.blockRanges = append(w.blockRanges, [2]uint64{lo, hi})

		return
	}
	w.numToks.Add(keys)
}

func chooseGroupStripes(specs []pendingFilterSpec, maxStripes int) int {
	if len(specs) == 0 || maxStripes <= 1 {
		return 1
	}
	// Match LXPT filterRounding=16 so small filter groups don't waste space on
	// mostly-empty stripes while large groups use the full FilterStripes (128).
	const filterRounding = 16
	totalBlocks := 0
	for i := range specs {
		rate := filterRateFor(&specs[i])
		// Always size cells via tokenfilter.Cells so mean tokens/cell <= maxCellTokens (128).
		cells := tokenfilter.Cells(len(specs[i].keys), 1)
		totalBlocks += cells * tokenfilter.Blocks(len(specs[i].keys), cells, rate)
	}
	stripes := maxStripes
	for stripes > 1 && stripes*filterRounding > totalBlocks {
		stripes >>= 1
	}

	return max(stripes, 1)
}

func filterRateFor(sp *pendingFilterSpec) float64 {
	switch {
	case sp.flags&part.FilterNgram != 0:
		return tokenfilter.NgramFalse
	case sp.colID == part.NoPath:
		return tokenfilter.SharedFalse
	default:
		return tokenfilter.ColumnFalse
	}
}

func (w *Writer) buildFilterSpecs(pending []pendingFilterSpec, stripes int, forceSharedRate bool) []part.FilterSpec {
	out := make([]part.FilterSpec, len(pending))
	for i := range pending {
		sp := &pending[i]
		rate := filterRateFor(sp)
		if forceSharedRate && rate < tokenfilter.SharedFalse {
			rate = tokenfilter.SharedFalse
		}
		cells := tokenfilter.Cells(len(sp.keys), stripes)
		per := tokenfilter.Blocks(len(sp.keys), cells, rate)
		data := tokenfilter.AppendFilter(nil, sp.keys, cells, per, &w.tfScratch)
		out[i] = part.FilterSpec{
			ColumnID: sp.colID,
			Kind:     sp.kind,
			CellsLog: uint8(bits.TrailingZeros(uint(cells))),
			Flags:    sp.flags,
			Data:     data,
		}
	}

	return out
}

func (w *Writer) appendPendingFilter(sp pendingFilterSpec) {
	w.pendingFilters = append(w.pendingFilters, sp)
	w.pendingFilterBytes += int64(len(sp.keys))*8 + 48
}

func (w *Writer) shouldFlushFilterGroup() bool {
	if w.pendingVBCount >= w.opts.FilterGroupVBlocks {
		return true
	}
	return w.opts.FilterGroupMaxBytes > 0 && w.pendingFilterBytes >= w.opts.FilterGroupMaxBytes
}

func (w *Writer) region1Len() int64 {
	return w.region1Spilled + int64(len(w.region1Buf))
}

func (w *Writer) spillRegion1IfNeeded() error {
	if w.opts.SpillThresholdBytes <= 0 || int64(len(w.region1Buf)) < w.opts.SpillThresholdBytes {
		return nil
	}
	if w.region1Spill == nil {
		f, err := os.CreateTemp(w.opts.SpillDir, "lxidx-r1-*.tmp")
		if err != nil {
			return err
		}
		w.region1Spill = f
		w.region1SpillPath = f.Name()
	}
	if err := writeAll(w.region1Spill, w.region1Buf); err != nil {
		return err
	}
	w.region1Spilled += int64(len(w.region1Buf))
	w.region1Buf = w.region1Buf[:0]

	return nil
}

func (w *Writer) makeStagedWord(vbIdx, colStatIdx int, dir, lists []byte, words int) (stagedWordIndex, error) {
	cost := int64(len(dir) + len(lists))
	w.stagedWordCost += cost
	if w.opts.SpillThresholdBytes > 0 && w.stagedWordRAM+cost > w.opts.SpillThresholdBytes {
		if w.wordSpill == nil {
			f, err := os.CreateTemp(w.opts.SpillDir, "lxidx-words-*.tmp")
			if err != nil {
				return stagedWordIndex{}, err
			}
			w.wordSpill = f
			w.wordSpillPath = f.Name()
		}
		dirOff := w.wordSpillSize
		if err := writeAll(w.wordSpill, dir); err != nil {
			return stagedWordIndex{}, err
		}
		w.wordSpillSize += int64(len(dir))
		listOff := w.wordSpillSize
		if err := writeAll(w.wordSpill, lists); err != nil {
			return stagedWordIndex{}, err
		}
		w.wordSpillSize += int64(len(lists))

		return stagedWordIndex{
			vblockIdx:    vbIdx,
			colStatIdx:   colStatIdx,
			dirSpillOff:  dirOff,
			dirLen:       len(dir),
			listSpillOff: listOff,
			listLen:      len(lists),
			words:        words,
		}, nil
	}
	w.stagedWordRAM += cost

	return stagedWordIndex{
		vblockIdx:    vbIdx,
		colStatIdx:   colStatIdx,
		dirBytes:     dir,
		listsBytes:   lists,
		dirSpillOff:  -1,
		dirLen:       len(dir),
		listSpillOff: -1,
		listLen:      len(lists),
		words:        words,
	}, nil
}

func (w *Writer) readStagedDir(sw *stagedWordIndex, dst []byte) ([]byte, error) {
	if sw.dirSpillOff < 0 {
		return append(dst, sw.dirBytes...), nil
	}
	start := len(dst)
	dst = slices.Grow(dst, sw.dirLen)[:start+sw.dirLen]
	if _, err := w.wordSpill.ReadAt(dst[start:], sw.dirSpillOff); err != nil {
		return nil, err
	}

	return dst, nil
}

func (w *Writer) writeStagedLists(out io.Writer, sw *stagedWordIndex, scratch []byte) ([]byte, error) {
	if sw.listSpillOff < 0 {
		return scratch, writeAll(out, sw.listsBytes)
	}
	if cap(scratch) < sw.listLen {
		scratch = make([]byte, sw.listLen)
	} else {
		scratch = scratch[:sw.listLen]
	}
	if _, err := w.wordSpill.ReadAt(scratch, sw.listSpillOff); err != nil {
		return scratch, err
	}

	return scratch, writeAll(out, scratch)
}

func (w *Writer) closeRegion1Spill() {
	if w.region1Spill != nil {
		_ = w.region1Spill.Close()
		w.region1Spill = nil
	}
	if w.region1SpillPath != "" {
		_ = os.Remove(w.region1SpillPath)
		w.region1SpillPath = ""
	}
	w.region1Spilled = 0
}

func (w *Writer) closeWordSpill() {
	if w.wordSpill != nil {
		_ = w.wordSpill.Close()
		w.wordSpill = nil
	}
	if w.wordSpillPath != "" {
		_ = os.Remove(w.wordSpillPath)
		w.wordSpillPath = ""
	}
	w.wordSpillSize = 0
}

// Abort releases all memory budget charges and removes temporary spill files
// when the caller abandons a Writer without calling Close.
func (w *Writer) Abort() {
	if w.closed {
		return
	}
	w.closed = true
	w.closeRegion1Spill()
	w.closeWordSpill()
	w.acct.ReleaseAll()
}

func (w *Writer) flushFilterGroup() error {
	if w.pendingVBCount == 0 {
		return nil
	}
	vbStart := w.pendingVBStart
	vbEnd := vbStart + w.pendingVBCount
	defer func() {
		clear(w.pendingFilters)
		w.pendingFilters = w.pendingFilters[:0]
		w.pendingFilterBytes = 0
		w.pendingVBCount = 0
	}()

	if len(w.pendingFilters) == 0 {
		firstIdx := uint32(len(w.filterEntries) / part.FilterEntrySize)
		for vb := vbStart; vb < vbEnd; vb++ {
			w.vblocks[vb].FirstFilterIdx = firstIdx
		}

		return nil
	}

	// Budget check: ensure Region 1 never consumes the entire overhead budget.
	// Reserve headroom for Header (64B) + Trailer (32B) + minimal Hotcache.
	filterCap := int64(0)
	if w.maxBytes > 0 {
		minHotReserve := int64(len(w.vblocks))*VBlockEntrySize + 4096
		filterCap = w.maxBytes - HeaderSize - TrailerSize - minHotReserve
		if filterCap < 0 {
			filterCap = 0
		}
	}

	tryEncode := func(specs []pendingFilterSpec, forceSharedRate bool) ([]byte, part.FilterGroupMeta, error) {
		if len(specs) == 0 {
			return nil, part.FilterGroupMeta{}, nil
		}
		stripes := chooseGroupStripes(specs, w.opts.FilterStripes)
		built := w.buildFilterSpecs(specs, stripes, forceSharedRate)

		return part.EncodeFilterGroup(nil, built, stripes, &w.fgScratch)
	}

	active := w.pendingFilters
	encoded, meta, err := tryEncode(active, false)
	if err != nil {
		return err
	}

	// Deterministic degradation if Region 1 threatens MaxOverheadRatio:
	// 1. Drop n-gram filters first.
	// 2. Downgrade per-column filter false-positive rate (1/800 -> 1/200).
	// 3. Merge own string filters into shared string filter per vblock.
	// 4. If still over filterCap, skip filter group for these vblocks.
	projected := func(encLen int) int64 {
		curOff := int64(HeaderSize) + w.region1Len()
		alignedOff := (curOff + FilterPageSize - 1) &^ (FilterPageSize - 1)

		return alignedOff - HeaderSize + int64(encLen)
	}

	if w.maxBytes > 0 && projected(len(encoded)) > filterCap {
		noNgram := make([]pendingFilterSpec, 0, len(active))
		for _, sp := range active {
			if !sp.isNgram {
				noNgram = append(noNgram, sp)
			}
		}
		w.droppedNgrams = true
		active = noNgram
		encoded, meta, err = tryEncode(active, false)
		if err != nil {
			return err
		}
	}
	if w.maxBytes > 0 && len(encoded) > 0 && projected(len(encoded)) > filterCap {
		encoded, meta, err = tryEncode(active, true)
		if err != nil {
			return err
		}
	}
	if w.maxBytes > 0 && len(encoded) > 0 && projected(len(encoded)) > filterCap {
		active = coalesceOwnToShared(active)
		encoded, meta, err = tryEncode(active, true)
		if err != nil {
			return err
		}
	}
	if w.maxBytes > 0 && len(encoded) > 0 && projected(len(encoded)) > filterCap {
		// Cannot fit even shared filter group inside cap; omit filter group cleanly.
		firstIdx := uint32(len(w.filterEntries) / part.FilterEntrySize)
		for vb := vbStart; vb < vbEnd; vb++ {
			w.vblocks[vb].FirstFilterIdx = firstIdx
		}

		return nil
	}
	if len(encoded) == 0 {
		firstIdx := uint32(len(w.filterEntries) / part.FilterEntrySize)
		for vb := vbStart; vb < vbEnd; vb++ {
			w.vblocks[vb].FirstFilterIdx = firstIdx
		}

		return nil
	}

	// 4 KiB page-align every emitted filter group in Region 1.
	absOff := uint64(HeaderSize) + uint64(w.region1Len())
	alignedOff := (absOff + FilterPageSize - 1) &^ (FilterPageSize - 1)
	if pad := int(alignedOff - absOff); pad > 0 {
		w.region1Buf = append(w.region1Buf, make([]byte, pad)...)
	}

	groupIdx := uint16(len(w.filterGroups))
	baseFilterIdx := uint32(len(w.filterEntries) / part.FilterEntrySize)
	w.filterEntries = append(w.filterEntries, meta.Entries...)
	w.region1Buf = append(w.region1Buf, encoded...)
	w.filterGroups = append(w.filterGroups, FilterGroupEntry{
		Off:            alignedOff,
		Size:           uint64(len(encoded)),
		Stripes:        meta.Stripes,
		StripeBlocks:   meta.StripeBlocks,
		FirstFilterIdx: baseFilterIdx,
		EndFilterIdx:   uint32(len(w.filterEntries) / part.FilterEntrySize),
	})

	// Record each vblock's FilterGroupIdx and FirstFilterIdx.
	spIdx := 0
	for vb := vbStart; vb < vbEnd; vb++ {
		for spIdx < len(active) && active[spIdx].vblockIdx < vb {
			spIdx++
		}
		w.vblocks[vb].FilterGroupIdx = groupIdx
		w.vblocks[vb].FirstFilterIdx = baseFilterIdx + uint32(spIdx)
	}

	if err := w.spillRegion1IfNeeded(); err != nil {
		return err
	}

	return w.updateMemAccount()
}

func coalesceOwnToShared(specs []pendingFilterSpec) []pendingFilterSpec {
	var out []pendingFilterSpec
	i := 0
	for i < len(specs) {
		vb := specs[i].vblockIdx
		j := i
		for j < len(specs) && specs[j].vblockIdx == vb {
			j++
		}
		var merged tokenfilter.Set
		for k := i; k < j; k++ {
			sp := &specs[k]
			if sp.kind == uint8(vec.KindInt) {
				out = append(out, *sp)

				continue
			}
			merged.Add(sp.keys)
		}
		if keys := merged.Keys(); len(keys) > 0 {
			out = append(out, pendingFilterSpec{
				vblockIdx: vb,
				colID:     part.NoPath,
				kind:      0,
				flags:     part.FilterPrefix4,
				keys:      slices.Clone(keys),
			})
		}
		i = j
	}

	return out
}

func (w *Writer) updateMemAccount() error {
	total := int64(len(w.region1Buf)) +
		w.pendingFilterBytes +
		int64(len(w.filterEntries)) +
		int64(len(w.vblocks))*VBlockEntrySize +
		int64(len(w.colStats))*96 +
		int64(len(w.constArena)) +
		int64(len(w.timeCountsBuf)) +
		int64(len(w.numRangesBuf)) +
		w.stagedWordRAM +
		w.rgRAMBytes

	return w.acct.SetNow(total)
}

// Stats returns the WriteStats captured when Close completed.
func (w *Writer) Stats() WriteStats { return w.stats }

// Close finalizes all regions, enforces MaxOverheadRatio, writes the complete
// LXIX v1 file to the underlying io.Writer, and releases memory budget holds.
func (w *Writer) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	defer func() {
		w.closeRegion1Spill()
		w.closeWordSpill()
		w.acct.ReleaseAll()
	}()

	if err := w.flushFilterGroup(); err != nil {
		return err
	}

	// Recompute exact FlagHasNgramFilters from emitted filter entries.
	w.headerFlags &^= FlagHasNgramFilters
	numFilters := len(w.filterEntries) / part.FilterEntrySize
	for i := range numFilters {
		if e, ok := part.DecodeFilterEntry(w.filterEntries, i); ok && e.Flags&part.FilterNgram != 0 {
			w.headerFlags |= FlagHasNgramFilters

			break
		}
	}

	// Assemble Region 2 (WORD_DIRS) and Region 3 (WORD_LISTS), deterministically
	// trimming word indexes if total emitted size would exceed MaxOverheadRatio.
	region1Off := uint64(HeaderSize)
	if len(w.filterGroups) > 0 {
		region1Off = w.filterGroups[0].Off
	}
	region2Off := uint64(HeaderSize) + uint64(w.region1Len())

	keepWords := len(w.stagedWords)
	var region2Buf, hotcacheBuf []byte
	var wordDirGroups []WordDirGroupEntry
	var region3Len, region3Off, hotcacheOff uint64

	for {
		var err error
		region2Buf, region3Len, wordDirGroups, err = w.assembleWordRegions(region2Off, keepWords)
		if err != nil {
			return err
		}
		region3Off = region2Off + uint64(len(region2Buf))
		hotcacheOff = region3Off + region3Len
		if keepWords > 0 && len(wordDirGroups) > 0 {
			w.headerFlags |= FlagHasWordIndex
		} else {
			w.headerFlags &^= FlagHasWordIndex
		}

		hotcacheBuf, err = w.encodeHotcache(region1Off, region2Off, region3Off, hotcacheOff, wordDirGroups)
		if err != nil {
			return err
		}
		totalSize := int64(hotcacheOff) + int64(len(hotcacheBuf)) + TrailerSize
		if w.maxBytes == 0 || totalSize <= w.maxBytes {
			break
		}
		if keepWords > 0 {
			over := totalSize - w.maxBytes
			// Drop staged word indexes from the back until we recover >= over bytes.
			dropped := int64(0)
			for keepWords > 0 && dropped < over {
				keepWords--
				dropped += int64(w.stagedWords[keepWords].dirLen + w.stagedWords[keepWords].listLen)
			}

			continue
		}
		// Even with 0 word indexes we exceed maxBytes: try dropping optional filter groups.
		if len(w.filterGroups) > 0 {
			w.closeRegion1Spill()
			w.region1Buf = nil
			w.filterEntries = nil
			w.filterGroups = nil
			for i := range w.vblocks {
				w.vblocks[i].FilterGroupIdx = NoGroupIdx
				w.vblocks[i].FirstFilterIdx = 0
			}
			w.headerFlags &^= FlagHasNumericFilters | FlagHasNgramFilters
			region1Off = HeaderSize
			region2Off = HeaderSize

			continue
		}
		// Drop optional low-cardinality counts and timecounts as last resort.
		if !w.opts.NoCounts || !w.opts.NoTimeCounts {
			w.opts.NoCounts = true
			w.opts.NoTimeCounts = true
			w.headerFlags &^= FlagHasCounts | FlagHasTimeCounts
			w.timeCountsBuf = w.timeCountsBuf[:0]
			for range w.vblocks {
				w.timeCountsBuf = binary.AppendUvarint(w.timeCountsBuf, 0)
			}

			continue
		}

		return fmt.Errorf("%w: minimum sidecar %d bytes exceeds cap %d bytes (%.2f%% of %d)",
			ErrOverheadExceeded, totalSize, w.maxBytes, w.opts.MaxOverheadRatio*100, w.opts.Source.Size)
	}

	numRG := uint32(0)
	if w.hasVBlocks {
		numRG = w.maxRGSeen + 1
	}
	for i := range w.pageDirs {
		if w.pageDirs[i].RowGroupIdx+1 > numRG {
			numRG = w.pageDirs[i].RowGroupIdx + 1
		}
	}

	hdr := Header{
		Version:        FormatVersion,
		Flags:          w.headerFlags,
		SourceSize:     uint64(w.opts.Source.Size),
		SourceURIHash:  w.opts.Source.URIHash(),
		SourceETagHash: w.opts.Source.ETagHash(),
		SourceRows:     w.totalRows,
		NumRowGroups:   numRG,
		NumVBlocks:     uint32(len(w.vblocks)),
		HotcacheOff:    hotcacheOff,
	}
	hdrBytes := hdr.AppendMarshal(make([]byte, 0, HeaderSize))

	tr := Trailer{
		HotcacheOff:   hotcacheOff,
		HotcacheLen:   uint64(len(hotcacheBuf)),
		HotcacheCRC32: crc32.Checksum(hotcacheBuf, castagnoli),
		Region2Off:    region2Off,
	}
	trBytes := tr.AppendMarshal(make([]byte, 0, TrailerSize))

	if err := writeAll(w.w, hdrBytes); err != nil {
		return err
	}
	if w.region1Spill != nil {
		if _, err := w.region1Spill.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if _, err := io.CopyBuffer(w.w, w.region1Spill, make([]byte, 64<<10)); err != nil {
			return err
		}
	}
	if err := writeAll(w.w, w.region1Buf); err != nil {
		return err
	}
	if err := writeAll(w.w, region2Buf); err != nil {
		return err
	}
	if keepWords > 0 {
		if err := w.writeRegion3(w.w, keepWords); err != nil {
			return err
		}
	}
	if err := writeAll(w.w, hotcacheBuf); err != nil {
		return err
	}
	if err := writeAll(w.w, trBytes); err != nil {
		return err
	}

	totalBytes := int64(hotcacheOff) + int64(len(hotcacheBuf)) + TrailerSize
	ratio := 0.0
	if w.opts.Source.Size > 0 {
		ratio = float64(totalBytes) / float64(w.opts.Source.Size)
	}
	w.stats = WriteStats{
		TotalBytes:    totalBytes,
		Region1Bytes:  w.region1Len(),
		Region2Bytes:  int64(len(region2Buf)),
		Region3Bytes:  int64(region3Len),
		HotcacheBytes: int64(len(hotcacheBuf)),
		HotcacheOff:   hotcacheOff,
		VBlocks:       len(w.vblocks),
		FilterGroups:  len(w.filterGroups),
		WordIndexes:   keepWords,
		OverheadRatio: ratio,
	}

	return nil
}

func (w *Writer) writeRegion3(out io.Writer, keepWords int) error {
	active := w.stagedWords[:keepWords]
	numWordGroups := (len(w.vblocks) + WordDirGroupSize - 1) / WordDirGroupSize
	idx := 0
	var scratch []byte
	for bg := range numWordGroups {
		vbLo := bg * WordDirGroupSize
		vbHi := min(vbLo+WordDirGroupSize, len(w.vblocks))
		for idx < len(active) && active[idx].vblockIdx < vbHi {
			sw := &active[idx]
			if sw.vblockIdx < vbLo {
				idx++

				continue
			}
			var err error
			scratch, err = w.writeStagedLists(out, sw, scratch)
			if err != nil {
				return err
			}
			idx++
		}
	}

	return nil
}

func (w *Writer) assembleWordRegions(region2Off uint64, keepWords int) (region2Buf []byte, region3Len uint64, groups []WordDirGroupEntry, err error) {
	// Clear prior word-index locators on VBlocks and ColStats.
	for i := range w.vblocks {
		w.vblocks[i].WordDirGroupIdx = NoGroupIdx
	}
	for i := range w.colStats {
		w.colStats[i].Flags &^= StatHasWordIndex
		w.colStats[i].WordDirOff = 0
		w.colStats[i].WordDirLen = 0
		w.colStats[i].WordListsOff = 0
		w.colStats[i].WordListsLen = 0
	}
	if keepWords == 0 {
		return nil, 0, nil, nil
	}

	enc, _ := zstdCodecs()
	var zbuf []byte
	var rawGroup []byte

	// Group staged word indexes by block-group of WordDirGroupSize (16) vblocks.
	active := w.stagedWords[:keepWords]
	numWordGroups := (len(w.vblocks) + WordDirGroupSize - 1) / WordDirGroupSize
	idx := 0
	for bg := range numWordGroups {
		vbLo := bg * WordDirGroupSize
		vbHi := min(vbLo+WordDirGroupSize, len(w.vblocks))
		rawGroup = rawGroup[:0]

		hasAny := false
		for idx < len(active) && active[idx].vblockIdx < vbHi {
			sw := &active[idx]
			if sw.vblockIdx < vbLo {
				idx++

				continue
			}
			hasAny = true
			dirOff := uint32(len(rawGroup))
			rawGroup, err = w.readStagedDir(sw, rawGroup)
			if err != nil {
				return nil, 0, nil, err
			}

			listsOff := region3Len
			region3Len += uint64(sw.listLen)

			st := &w.colStats[sw.colStatIdx]
			st.Flags |= StatHasWordIndex
			st.WordDirOff = dirOff
			st.WordDirLen = uint32(sw.dirLen)
			st.WordListsOff = listsOff
			st.WordListsLen = uint32(sw.listLen)
			idx++
		}
		if !hasAny {
			continue
		}

		wgIdx := uint16(len(groups))
		for vb := vbLo; vb < vbHi; vb++ {
			w.vblocks[vb].WordDirGroupIdx = wgIdx
		}
		off := region2Off + uint64(len(region2Buf))
		stored := rawGroup
		compressed := uint8(0)
		if len(rawGroup) >= 512 {
			zbuf = enc.EncodeAll(rawGroup, zbuf[:0])
			if len(zbuf) < len(rawGroup)-16 {
				stored = zbuf
				compressed = 1
			}
		}
		crc := crc32.Checksum(stored, castagnoli)
		region2Buf = append(region2Buf, stored...)
		groups = append(groups, WordDirGroupEntry{
			Off:        off,
			StoredLen:  uint32(len(stored)),
			RawLen:     uint32(len(rawGroup)),
			CRC32C:     crc,
			Compressed: compressed,
		})
	}

	return region2Buf, region3Len, groups, nil
}

type hotSection struct {
	id     uint16
	flags  uint16
	stored []byte
	rawLen uint32
}

func (w *Writer) encodeHotcache(
	region1Off, region2Off, region3Off, hotcacheOff uint64,
	wordDirGroups []WordDirGroupEntry,
) ([]byte, error) {
	enc, _ := zstdCodecs()
	var sections []hotSection
	addSec := func(id uint16, raw []byte, compressMin int) {
		if len(raw) == 0 {
			return
		}
		flags := uint16(0)
		stored := raw
		if compressMin > 0 && len(raw) >= compressMin {
			z := enc.EncodeAll(raw, nil)
			if len(z) < len(raw)-16 {
				stored = z
				flags = hotSecFlagZstd
			}
		}
		sections = append(sections, hotSection{
			id:     id,
			flags:  flags,
			stored: stored,
			rawLen: uint32(len(raw)),
		})
	}

	// Determine whether file-level counts exist before encoding Section 1 so
	// headerFlags is finalized in a single pass.
	countedCols := 0
	if !w.opts.NoCounts {
		for i := range w.counts {
			if !w.counts[i].off && len(w.counts[i].rows) > 0 {
				countedCols++
			}
		}
	}
	if countedCols > 0 {
		w.headerFlags |= FlagHasCounts
	} else {
		w.headerFlags &^= FlagHasCounts
	}

	// Section 1: Source Descriptor.
	numRG := uint32(0)
	if w.hasVBlocks {
		numRG = w.maxRGSeen + 1
	}
	for i := range w.pageDirs {
		if w.pageDirs[i].RowGroupIdx+1 > numRG {
			numRG = w.pageDirs[i].RowGroupIdx + 1
		}
	}
	var s1 []byte
	s1 = appendStr(s1, w.opts.Source.URI)
	s1 = binary.LittleEndian.AppendUint64(s1, uint64(w.opts.Source.Size))
	s1 = appendStr(s1, w.opts.Source.ETag)
	s1 = binary.LittleEndian.AppendUint64(s1, w.opts.Source.SchemaHash)
	s1 = binary.LittleEndian.AppendUint64(s1, w.totalRows)
	s1 = binary.LittleEndian.AppendUint32(s1, numRG)
	s1 = binary.LittleEndian.AppendUint32(s1, uint32(len(w.vblocks)))
	s1 = binary.LittleEndian.AppendUint32(s1, w.opts.VBlockRows)
	s1 = binary.LittleEndian.AppendUint32(s1, w.headerFlags)
	s1 = binary.LittleEndian.AppendUint64(s1, region1Off)
	s1 = binary.LittleEndian.AppendUint64(s1, region2Off)
	s1 = binary.LittleEndian.AppendUint64(s1, region3Off)
	s1 = binary.LittleEndian.AppendUint64(s1, hotcacheOff)
	s1 = binary.LittleEndian.AppendUint64(s1, w.opts.ParquetFooterOff)
	s1 = binary.LittleEndian.AppendUint32(s1, w.opts.ParquetFooterLen)
	s1 = binary.AppendVarint(s1, int64(w.opts.IcebergSchemaID))
	addSec(hotSecSourceDesc, s1, 0)

	// Section 2: Path & Column Table.
	var s2 []byte
	s2 = binary.AppendUvarint(s2, uint64(len(w.cols)))
	for i := range w.cols {
		c := &w.cols[i]
		s2 = appendStr(s2, c.Path)
		var cflags uint8
		if c.NoWords {
			cflags |= 1
		}
		if c.ParentPath != "" || c.SubKey != "" {
			cflags |= 2
		}
		s2 = append(s2, uint8(c.Kind), cflags)
		s2 = binary.AppendUvarint(s2, uint64(c.LeafColIdx))
		s2 = binary.AppendVarint(s2, int64(c.IcebergFieldID))
		if cflags&2 != 0 {
			s2 = appendStr(s2, c.ParentPath)
			s2 = appendStr(s2, c.SubKey)
		}
	}
	addSec(hotSecColumns, s2, 4096)

	// Section 3: Virtual Block Index (fixed 48B/vblock).
	if len(w.vblocks) > 0 {
		s3 := make([]byte, 0, len(w.vblocks)*VBlockEntrySize)
		for i := range w.vblocks {
			s3 = appendVBlockEntry(s3, w.vblocks[i])
		}
		addSec(hotSecVBlocks, s3, 4096)
	}

	// Section 4: Filter, Group & WordDirGroup Directory.
	if len(w.filterGroups) > 0 || len(wordDirGroups) > 0 {
		var s4 []byte
		s4 = binary.AppendUvarint(s4, uint64(len(w.filterEntries)/part.FilterEntrySize))
		s4 = append(s4, w.filterEntries...)
		s4 = binary.AppendUvarint(s4, uint64(len(w.filterGroups)))
		for i := range w.filterGroups {
			g := &w.filterGroups[i]
			s4 = binary.LittleEndian.AppendUint64(s4, g.Off)
			s4 = binary.LittleEndian.AppendUint64(s4, g.Size)
			s4 = binary.LittleEndian.AppendUint32(s4, g.Stripes)
		}
		s4 = binary.AppendUvarint(s4, uint64(len(wordDirGroups)))
		for i := range wordDirGroups {
			wg := &wordDirGroups[i]
			s4 = binary.LittleEndian.AppendUint64(s4, wg.Off)
			s4 = binary.LittleEndian.AppendUint32(s4, wg.StoredLen)
			s4 = binary.LittleEndian.AppendUint32(s4, wg.RawLen)
			s4 = binary.LittleEndian.AppendUint32(s4, wg.CRC32C)
			s4 = append(s4, wg.Compressed)
		}
		addSec(hotSecFilters, s4, 4096)
	}

	// Section 5: File-Level Low-Cardinality Counts.
	if countedCols > 0 {
		var s5 []byte
		s5 = binary.AppendUvarint(s5, uint64(countedCols))
		for colID := range w.counts {
			ct := &w.counts[colID]
			if ct.off || len(ct.rows) == 0 {
				continue
			}
			// Sort values lexicographically (matching part.Part.Counts).
			order := make([]int, len(ct.vals))
			for k := range order {
				order[k] = k
			}
			slices.SortFunc(order, func(a, b int) int {
				return bytes.Compare(ct.vals[a], ct.vals[b])
			})
			s5 = binary.AppendUvarint(s5, uint64(colID))
			s5 = binary.AppendUvarint(s5, uint64(len(order)))
			for _, k := range order {
				s5 = binary.AppendUvarint(s5, uint64(len(ct.vals[k])))
				s5 = append(s5, ct.vals[k]...)
				s5 = binary.AppendUvarint(s5, ct.rows[k])
			}
		}
		addSec(hotSecCounts, s5, 4096)
	}

	// Section 6: Per-VBlock TimeCounts.
	if w.headerFlags&FlagHasTimeCounts != 0 && len(w.timeCountsBuf) > 0 {
		addSec(hotSecTimeCounts, w.timeCountsBuf, 512)
	}

	// Section 7: Per-VBlock Column Stats.
	if len(w.colStats) > 0 {
		var s7 []byte
		s7 = binary.AppendUvarint(s7, uint64(len(w.colStats)))
		for i := range w.colStats {
			st := &w.colStats[i]
			s7 = binary.AppendUvarint(s7, uint64(st.ColID))
			s7 = append(s7, st.Flags)
			s7 = binary.AppendUvarint(s7, uint64(st.NullCount))
			if st.Flags&StatHasMinMaxInt != 0 {
				s7 = binary.AppendVarint(s7, st.MinInt)
				s7 = binary.AppendVarint(s7, st.MaxInt)
			}
			if st.Flags&StatHasMinMaxFloat != 0 {
				s7 = binary.LittleEndian.AppendUint64(s7, float64Bits(st.MinFloat))
				s7 = binary.LittleEndian.AppendUint64(s7, float64Bits(st.MaxFloat))
			}
			if st.Flags&StatHasConst != 0 {
				s7 = binary.AppendUvarint(s7, uint64(len(st.ConstVal)))
				s7 = append(s7, st.ConstVal...)
			}
			if st.Flags&StatHasWordIndex != 0 {
				s7 = binary.AppendUvarint(s7, uint64(st.WordDirOff))
				s7 = binary.AppendUvarint(s7, uint64(st.WordDirLen))
				s7 = binary.AppendUvarint(s7, st.WordListsOff)
				s7 = binary.AppendUvarint(s7, uint64(st.WordListsLen))
			}
		}
		addSec(hotSecColStats, s7, 2048)
	}

	// Section 8: Per-VBlock Fallback NumRanges.
	if len(w.numRangesBuf) > 0 {
		addSec(hotSecNumRanges, w.numRangesBuf, 2048)
	}

	// Section 9: Synthesized Parquet PageDir (Zstd-compressed).
	if len(w.pageDirs) > 0 {
		rawPD, err := EncodePageDir(nil, w.pageDirs)
		if err != nil {
			return nil, err
		}
		addSec(hotSecPageDir, rawPD, 256)
	}

	// Assemble HOTCACHE table + contiguous section payloads.
	tableBytes := hotTableHeaderSize + len(sections)*hotSecDescSize
	totalPayload := 0
	for i := range sections {
		totalPayload += len(sections[i].stored)
	}
	out := make([]byte, 0, tableBytes+totalPayload)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(sections)))
	out = binary.LittleEndian.AppendUint16(out, 0)
	curOff := uint32(tableBytes)
	for i := range sections {
		sec := &sections[i]
		out = binary.LittleEndian.AppendUint16(out, sec.id)
		out = binary.LittleEndian.AppendUint16(out, sec.flags)
		out = binary.LittleEndian.AppendUint32(out, curOff)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(sec.stored)))
		out = binary.LittleEndian.AppendUint32(out, sec.rawLen)
		curOff += uint32(len(sec.stored))
	}
	for i := range sections {
		out = append(out, sections[i].stored...)
	}

	return out, nil
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}

	return nil
}
