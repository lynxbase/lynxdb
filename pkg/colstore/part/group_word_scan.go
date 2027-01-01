package part

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// GroupBlockStatus describes how a single string column presents in a block
// visited by GroupWordCursor without opening a full Block.
type GroupBlockStatus uint8

const (
	// GroupBlockFallback indicates the block lacks a WordIndex for the target
	// string column (or cannot be bound in group-batch mode) and should fall
	// back to normal block scanning.
	GroupBlockFallback GroupBlockStatus = iota
	// GroupBlockIndexed indicates x has been bound to the block's WordIndex.
	GroupBlockIndexed
	// GroupBlockAbsent indicates the target string column is absent in the block.
	GroupBlockAbsent
	// GroupBlockConst indicates the target string column is encConst; ref holds
	// its constant bytes and non-null count.
	GroupBlockConst
)

// HasGroupWordIndex reports whether p stores WordIndex directories and lists
// co-located behind each filter group (IncompatGroupWordIndex).
func (p *Part) HasGroupWordIndex() bool {
	return p.hasGroupWordIndex() && len(p.groups) > 0
}

// NumGroups returns the number of filter groups in p.
func (p *Part) NumGroups() int { return len(p.groups) }

// GroupWordColExists reports whether filter group g has a co-located
// GroupWordDirs run for (pathID, vec.KindString).
func (p *Part) GroupWordColExists(g int, pathID uint32) bool {
	if g < 0 || g >= len(p.groups) {
		return false
	}
	_, col := p.groups[g].findWordCol(pathID, vec.KindString)

	return col != nil
}

// GroupBlockRange returns the half-open block index range [start, end)
// belonging to filter group g in O(log NumBlocks).
func (p *Part) GroupBlockRange(g int) (start, end int) {
	n := p.NumBlocks()
	if g < 0 || g >= len(p.groups) || n == 0 {
		return 0, 0
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if p.groupOf(mid) < g {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	start = lo
	lo, hi = start, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if p.groupOf(mid) <= g {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return start, lo
}

// GroupBlockEntry holds block-directory metadata resolved for one block in a
// GroupWordCursor batch before binding its WordIndex.
type GroupBlockEntry struct {
	Blk    int
	Rows   int
	Status GroupBlockStatus
	Ref    ColumnRef
}

// GroupWordCursor binds WordIndex instances across blocks of a single filter
// group for one (pathID, vec.KindString) column without calling OpenBlock or
// allocating per-block column tables.
type GroupWordCursor struct {
	ctx        context.Context
	p          *Part
	g          *filterGroup
	col        *groupWordCol
	colIdx     int
	pathID     uint32
	hasDirLen  bool
	colDirs    []byte
	colDirsOff uint64
	pinned     bool
	pinView    SectionView
	blkView    SectionView
	blkPinned  bool
}

// InitLazy binds c to filter group groupIdx of p for (pathID, vec.KindString)
// without advising or pinning GroupWordDirs. Call PrepareBlocks with surviving
// blocks to issue subrange read-ahead or pins, or call Init for full-group
// eager setup. Returns false if the group has no WordIndex run for pathID.
func (c *GroupWordCursor) InitLazy(ctx context.Context, p *Part, groupIdx int, pathID uint32) bool {
	c.releaseBlkPin()
	c.releaseGroupPin()
	if !p.hasGroupWordIndex() || groupIdx < 0 || groupIdx >= len(p.groups) {
		return false
	}
	g := &p.groups[groupIdx]
	ci, col := g.findWordCol(pathID, vec.KindString)
	if col == nil || col.dirsLen == 0 {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.ctx = ctx
	c.p = p
	c.g = g
	c.col = col
	c.colIdx = ci
	c.pathID = pathID
	c.hasDirLen = p.compatFlags&CompatIndexDirLen != 0
	c.colDirs = nil
	c.colDirsOff = 0

	return true
}

// Init binds c to filter group groupIdx of p for (pathID, vec.KindString),
// advising or pinning the group's contiguous GroupWordDirs run once.
// Returns (false, nil) if the group has no WordIndex run for pathID.
func (c *GroupWordCursor) Init(ctx context.Context, p *Part, groupIdx int, pathID uint32) (bool, error) {
	if !c.InitLazy(ctx, p, groupIdx, pathID) {
		return false, nil
	}
	g := c.g
	col := c.col
	c.colDirsOff = col.dirsOff

	absOff := g.wordDirsOff + col.dirsOff
	if p.blocks != nil {
		word, bit := &g.wordDirsAdvised[c.colIdx>>6], uint64(1)<<(uint(c.colIdx)&63)
		if p.readAhead != nil && word.Load()&bit == 0 {
			word.Or(bit)
			p.readAhead(int(absOff), int(col.dirsLen))
		}
		c.colDirs = p.blocks[absOff : absOff+col.dirsLen]

		return true, nil
	}
	if p.source == nil {
		return false, ErrCorrupt
	}
	if col.dirsLen <= maxGroupWordDirsPin {
		view, err := p.source.PinRange(c.ctx, int64(absOff), int64(col.dirsLen))
		if err != nil {
			return false, err
		}
		if uint64(len(view.Data)) != col.dirsLen {
			view.Release()

			return false, ErrCorrupt
		}
		c.pinView = view
		c.pinned = true
		c.colDirs = view.Data
	} else {
		c.colDirs = nil
	}

	return true, nil
}

// PrepareBlocks resolves block directories for blks (ascending block indices
// within c's filter group) into dst and issues GroupWordDirs read-ahead or a
// single tight PinRange covering only the GroupBlockIndexed entries.
func (c *GroupWordCursor) PrepareBlocks(blks []int, dst []GroupBlockEntry) ([]GroupBlockEntry, error) {
	c.releaseBlkPin()
	c.releaseGroupPin()
	c.colDirs = nil
	c.colDirsOff = 0
	if len(blks) == 0 {
		return dst, nil
	}
	startIdx := len(dst)
	hasIndexed := false
	for _, blk := range blks {
		status, rows, ref, err := c.resolveBlockDir(blk)
		if err != nil {
			return nil, err
		}
		if status == GroupBlockIndexed {
			hasIndexed = true
		}
		dst = append(dst, GroupBlockEntry{
			Blk:    blk,
			Rows:   rows,
			Status: status,
			Ref:    ref,
		})
	}
	if !hasIndexed {
		return dst, nil
	}

	p := c.p
	g := c.g
	col := c.col
	batch := dst[startIdx:]
	if p.blocks != nil {
		absBase := g.wordDirsOff + col.dirsOff
		c.colDirs = p.blocks[absBase : absBase+col.dirsLen]
		c.colDirsOff = col.dirsOff
		if p.readAhead != nil {
			gWord, gBit := &g.wordDirsAdvised[c.colIdx>>6], uint64(1)<<(uint(c.colIdx)&63)
			if gWord.Load()&gBit == 0 {
				c.adviseIndexedDirsLocal(batch, gWord, gBit)
			}
		}

		return dst, nil
	}
	if p.source == nil {
		return nil, ErrCorrupt
	}

	colEnd := col.dirsOff + col.dirsLen
	var subOff, subEnd uint64
	validSpan := false
	for i := range batch {
		e := &batch[i]
		if e.Status != GroupBlockIndexed {
			continue
		}
		dirOff := uint64(e.Ref.wordDirOff)
		dirEnd := dirOff + uint64(e.Ref.indexDir)
		if dirOff < col.dirsOff || dirEnd > colEnd {
			validSpan = false

			break
		}
		if !validSpan {
			subOff, subEnd = dirOff, dirEnd
			validSpan = true
		} else {
			if dirOff < subOff {
				subOff = dirOff
			}
			if dirEnd > subEnd {
				subEnd = dirEnd
			}
		}
	}
	if validSpan && subEnd > subOff && subEnd-subOff <= maxGroupWordDirsPin {
		absOff := g.wordDirsOff + subOff
		pinLen := subEnd - subOff
		view, err := p.source.PinRange(c.ctx, int64(absOff), int64(pinLen))
		if err != nil {
			return nil, err
		}
		if uint64(len(view.Data)) != pinLen {
			view.Release()

			return nil, ErrCorrupt
		}
		c.pinView = view
		c.pinned = true
		c.colDirs = view.Data
		c.colDirsOff = subOff
	}

	return dst, nil
}

// adviseIndexedDirsLocal issues coalesced subrange readAhead calls for indexed
// entries whose per-slot advisedIndexDir bit is unset. It sets g.wordDirsAdvised
// only if a single advised span covers the entire col.dirsLen so partial group
// advice never suppresses advice for other sub-jobs or fallback scans.
func (c *GroupWordCursor) adviseIndexedDirsLocal(entries []GroupBlockEntry, gWord *atomic.Uint64, gBit uint64) {
	p := c.p
	g := c.g
	col := c.col
	colEnd := col.dirsOff + col.dirsLen
	gap := uint64(p.coalesceGap())
	fullFrom := g.wordDirsOff + col.dirsOff
	fullTo := g.wordDirsOff + colEnd

	haveSpan := false
	var curFrom, curTo uint64
	coveredFull := false

	for i := range entries {
		e := &entries[i]
		if e.Status != GroupBlockIndexed || e.Ref.indexDir == 0 {
			continue
		}
		dirOff := uint64(e.Ref.wordDirOff)
		dirEnd := dirOff + uint64(e.Ref.indexDir)
		if dirOff < col.dirsOff || dirEnd > colEnd {
			continue
		}
		word, bit := soundBit(p.advisedIndexDir, e.Ref.slot)
		if word.Load()&bit != 0 {
			continue
		}
		word.Or(bit)
		absFrom := g.wordDirsOff + dirOff
		absTo := g.wordDirsOff + dirEnd
		if !haveSpan {
			curFrom, curTo = absFrom, absTo
			haveSpan = true

			continue
		}
		if absFrom >= curFrom && absFrom <= curTo+gap {
			if absTo > curTo {
				curTo = absTo
			}

			continue
		}
		p.readAhead(int(curFrom), int(curTo-curFrom))
		if curFrom == fullFrom && curTo == fullTo {
			coveredFull = true
		}
		curFrom, curTo = absFrom, absTo
	}
	if haveSpan {
		p.readAhead(int(curFrom), int(curTo-curFrom))
		if curFrom == fullFrom && curTo == fullTo {
			coveredFull = true
		}
	}
	if coveredFull {
		gWord.Or(gBit)
	}
}

// Close releases any remote range pins held by c.
func (c *GroupWordCursor) Close() {
	c.releaseBlkPin()
	c.releaseGroupPin()
	c.p = nil
	c.g = nil
	c.col = nil
	c.colDirs = nil
}

func (c *GroupWordCursor) releaseGroupPin() {
	if c.pinned {
		c.pinView.Release()
		c.pinView = SectionView{}
		c.pinned = false
	}
}

func (c *GroupWordCursor) releaseBlkPin() {
	if c.blkPinned {
		c.blkView.Release()
		c.blkView = SectionView{}
		c.blkPinned = false
	}
}

func (c *GroupWordCursor) resolveBlockDir(blk int) (GroupBlockStatus, int, ColumnRef, error) {
	p := c.p
	e := p.index[blk*indexEntrySize:]
	rows := int(binary.LittleEndian.Uint32(e[0:]))
	if rows == 0 || rows > 1<<16 {
		return GroupBlockFallback, 0, ColumnRef{}, ErrCorrupt
	}
	dir, err := p.directoryCtx(c.ctx, blk, e)
	if err != nil {
		return GroupBlockFallback, 0, ColumnRef{}, err
	}
	n, size := binary.Uvarint(dir)
	if size <= 0 || n > uint64(len(dir)-size)/dirEntrySize {
		return GroupBlockFallback, 0, ColumnRef{}, ErrCorrupt
	}
	ents := dir[size : size+int(n)*dirEntrySize]
	stats := dir[size+int(n)*dirEntrySize:]

	targetKey := uint64(c.pathID)<<8 | uint64(vec.KindString)
	lo, hi := 0, int(n)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		me := ents[mid*dirEntrySize:]
		mk := uint64(binary.LittleEndian.Uint32(me))<<8 | uint64(me[4])
		if mk < targetKey {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= int(n) {
		return GroupBlockAbsent, rows, ColumnRef{}, nil
	}
	ent := ents[lo*dirEntrySize:]
	if binary.LittleEndian.Uint32(ent) != c.pathID || vec.Kind(ent[4]) != vec.KindString {
		return GroupBlockAbsent, rows, ColumnRef{}, nil
	}

	slotBase := (binary.LittleEndian.Uint32(e[40:]) + uint32(size)) / dirEntrySize
	ref := ColumnRef{
		PathID:   c.pathID,
		Kind:     vec.KindString,
		Count:    int(binary.LittleEndian.Uint32(ent[8:])),
		enc:      ent[5],
		flags:    ent[6],
		extFlags: ent[7],
		off:      binary.LittleEndian.Uint32(ent[12:]),
		length:   binary.LittleEndian.Uint32(ent[16:]),
		crc:      binary.LittleEndian.Uint32(ent[20:]),
		slot:     slotBase + uint32(lo),
	}
	readStats(stats, binary.LittleEndian.Uint32(ent[24:]), &ref, c.hasDirLen, true)
	if ref.bad {
		return GroupBlockFallback, 0, ColumnRef{}, ErrCorrupt
	}
	if ref.enc == encConst {
		return GroupBlockConst, rows, ref, nil
	}
	if ref.flags&flagIndexed == 0 || ref.index == 0 {
		return GroupBlockFallback, rows, ref, nil
	}

	return GroupBlockIndexed, rows, ref, nil
}

func (c *GroupWordCursor) bindIndexedRef(rows int, ref ColumnRef, x *WordIndex) error {
	p := c.p
	g := c.g
	var dirBuf []byte
	if c.colDirs != nil {
		relOff := uint64(ref.wordDirOff) - c.colDirsOff
		if uint64(ref.wordDirOff) < c.colDirsOff || relOff+uint64(ref.indexDir) > uint64(len(c.colDirs)) {
			return ErrCorrupt
		}
		dirBuf = c.colDirs[relOff : relOff+uint64(ref.indexDir)]
	} else if p.blocks != nil {
		col := c.col
		dirOff := uint64(ref.wordDirOff)
		dirEnd := dirOff + uint64(ref.indexDir)
		if dirOff < col.dirsOff || dirEnd > col.dirsOff+col.dirsLen {
			return ErrCorrupt
		}
		dirBuf = p.blocks[g.wordDirsOff+dirOff : g.wordDirsOff+dirEnd]
	} else {
		if p.source == nil {
			return ErrCorrupt
		}
		dirAbsOff := g.wordDirsOff + uint64(ref.wordDirOff)
		view, perr := p.source.PinRange(c.ctx, int64(dirAbsOff), int64(ref.indexDir))
		if perr != nil {
			return perr
		}
		if len(view.Data) != int(ref.indexDir) {
			view.Release()

			return ErrCorrupt
		}
		c.blkView = view
		c.blkPinned = true
		dirBuf = view.Data
	}

	soundWord, soundBitMask := soundBit(p.soundIndex, ref.slot)
	wasVerified := p.blocks != nil && soundWord.Load()&soundBitMask != 0
	var words, lists, wordBytes int
	if wasVerified {
		tr := dirBuf[len(dirBuf)-indexTrailer:]
		words = int(binary.LittleEndian.Uint32(tr[0:]))
		lists = int(binary.LittleEndian.Uint32(tr[4:]))
		wordBytes = int(binary.LittleEndian.Uint32(tr[8:]))
	} else {
		var ok bool
		words, lists, wordBytes, ok = ref.indexDirShape(dirBuf, true, g.wordListsLen)
		if !ok {
			return ErrCorrupt
		}
		tr := dirBuf[len(dirBuf)-indexTrailer:]
		if soundWord.Load()&soundBitMask == 0 {
			if crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli) != binary.LittleEndian.Uint32(tr[24:]) {
				return ErrCorrupt
			}
		}
	}

	universe := rows
	if ref.enc == encDict {
		universe = ref.Count
	}
	if err := bindWordDirChecked(dirBuf, words, lists, wordBytes, 12, universe, ref.enc == encDict, wasVerified, x); err != nil {
		return err
	}
	if !wasVerified {
		soundWord.Or(soundBitMask)
	}
	x.b = nil
	x.p = p
	x.ctx = c.ctx
	x.slot = ref.slot
	x.groupLists = true
	x.groupListsOff = g.wordListsOff
	x.listsOff = ref.wordListsOff
	x.lists = nil
	if x.secCount == 0 && p.blocks != nil {
		x.lists = p.blocks[g.wordListsOff+uint64(ref.wordListsOff) : g.wordListsOff+uint64(ref.wordListsOff)+uint64(lists)]
	}

	return nil
}

// BindResolved binds x to the WordIndex of an already-resolved GroupBlockIndexed
// entry returned by PrepareBlocks without re-reading the block directory.
func (c *GroupWordCursor) BindResolved(entry GroupBlockEntry, x *WordIndex) error {
	c.releaseBlkPin()
	if entry.Status != GroupBlockIndexed {
		return ErrCorrupt
	}

	return c.bindIndexedRef(entry.Rows, entry.Ref, x)
}

// BindBlock resolves (c.pathID, vec.KindString) in block blk and, when indexed,
// binds x directly to its GroupWordDirs entry without opening a full Block.
func (c *GroupWordCursor) BindBlock(blk int, x *WordIndex) (GroupBlockStatus, int, ColumnRef, error) {
	c.releaseBlkPin()
	status, rows, ref, err := c.resolveBlockDir(blk)
	if err != nil || status != GroupBlockIndexed {
		return status, rows, ref, err
	}
	if err := c.bindIndexedRef(rows, ref, x); err != nil {
		return GroupBlockFallback, 0, ColumnRef{}, err
	}

	return GroupBlockIndexed, rows, ref, nil
}

// IsGrouped reports whether x stores posting lists over row groups (groups > 0).
func (x *WordIndex) IsGrouped() bool { return x.groups != 0 }

// HasGroupCounts reports whether x carries per-group row counts in its
// directory (flagIndexGroupCounts) so CountGroupBitmap runs without loading codes.
func (x *WordIndex) HasGroupCounts() bool { return len(x.groupCounts) != 0 }

// OrWordsToGroups sets in dst (sized for vec.BitmapWords(x.Groups())) every
// group ID holding any word in ids, without loading or decoding group codes.
func (x *WordIndex) OrWordsToGroups(ids []int, dst vec.Bitmap) error {
	if len(ids) == 0 {
		return nil
	}
	if x.groups == 0 {
		return ErrCorrupt
	}
	if err := x.ensureListSections(ids, false); err != nil {
		return err
	}
	for _, i := range ids {
		meta := binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])
		if meta>>14 == listSingle {
			id := uint32(meta & maxListBytes)
			if int(id) >= x.groups {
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
		if err := orListBitmap(dst, list, uint16(meta>>14), x.groups); err != nil {
			return err
		}
	}

	return nil
}

// OrRangeToGroups sets in dst (sized for vec.BitmapWords(x.Groups())) every
// group ID holding any word in [lo, hi), without loading or decoding group codes.
func (x *WordIndex) OrRangeToGroups(lo, hi int, dst vec.Bitmap) error {
	if lo >= hi {
		return nil
	}
	if x.groups == 0 {
		return ErrCorrupt
	}
	if err := x.ensureRangeSections(lo, hi, false); err != nil {
		return err
	}
	for i := lo; i < hi; i++ {
		meta := binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])
		if meta>>14 == listSingle {
			id := uint32(meta & maxListBytes)
			if int(id) >= x.groups {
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
		if err := orListBitmap(dst, list, uint16(meta>>14), x.groups); err != nil {
			return err
		}
	}

	return nil
}

func (x *WordIndex) ensureGroupCodes() error {
	if x.codesLoaded {
		return nil
	}
	if x.secCount == 0 {
		if err := x.loadLists(); err != nil {
			return err
		}
		if err := x.readCodes(x.codesOff); err != nil {
			return err
		}
		x.codesLoaded = true

		return nil
	}

	return x.loadGroupCodes()
}

// CountGroupBitmap returns the number of rows whose group ID is set in member.
// When flagIndexGroupCounts is present in the directory, it sums per-group row
// counts directly without loading or decompressing group codes. When member is
// all-zero, it returns 0 without loading or decoding group codes.
func (x *WordIndex) CountGroupBitmap(member vec.Bitmap) (int, error) {
	if x.groups == 0 || len(member) < vec.BitmapWords(x.groups) {
		return 0, ErrCorrupt
	}
	words := vec.BitmapWords(x.groups)
	member = member[:words]
	if len(x.groupCounts) != 0 {
		n := 0
		gc := x.groupCounts
		if x.universe <= math.MaxUint16 {
			for wi, w := range member {
				base := wi << 6
				for w != 0 {
					g := base + bits.TrailingZeros64(w)
					w &= w - 1
					if g < x.groups {
						n += int(binary.LittleEndian.Uint16(gc[g*2:]))
					}
				}
			}
		} else {
			for wi, w := range member {
				base := wi << 6
				for w != 0 {
					g := base + bits.TrailingZeros64(w)
					w &= w - 1
					if g < x.groups {
						n += int(binary.LittleEndian.Uint32(gc[g*4:]))
					}
				}
			}
		}

		return n, nil
	}
	anySet := false
	for _, w := range member {
		if w != 0 {
			anySet = true

			break
		}
	}
	if !anySet {
		return 0, nil
	}
	if err := x.ensureGroupCodes(); err != nil {
		return 0, err
	}
	n := 0
	for _, k := range x.codes {
		n += int((member[k>>6] >> (k & 63)) & 1)
	}

	return n, nil
}

// OrGroupBitmapToRows sets bit r in dst for every row r whose group ID is set
// in member. When member is all-zero, it returns without loading group codes.
func (x *WordIndex) OrGroupBitmapToRows(member, dst vec.Bitmap) error {
	if x.groups == 0 || len(member) < vec.BitmapWords(x.groups) {
		return ErrCorrupt
	}
	member = member[:vec.BitmapWords(x.groups)]
	anySet := false
	for _, w := range member {
		if w != 0 {
			anySet = true

			break
		}
	}
	if !anySet {
		return nil
	}
	if err := x.ensureGroupCodes(); err != nil {
		return err
	}
	orGroupCodesBitmap(x.codes, member, dst)

	return nil
}

// AppendGroupBitmapRows appends to dst every ascending row r whose group ID is
// set in member. When member is all-zero, it returns without loading group codes.
func (x *WordIndex) AppendGroupBitmapRows(member vec.Bitmap, dst []uint32) ([]uint32, error) {
	if x.groups == 0 || len(member) < vec.BitmapWords(x.groups) {
		return dst, ErrCorrupt
	}
	member = member[:vec.BitmapWords(x.groups)]
	anySet := false
	for _, w := range member {
		if w != 0 {
			anySet = true

			break
		}
	}
	if !anySet {
		return dst, nil
	}
	if err := x.ensureGroupCodes(); err != nil {
		return dst, err
	}
	if len(member) == 1 {
		m0 := member[0]
		for r, k := range x.codes {
			if (m0>>k)&1 != 0 {
				dst = append(dst, uint32(r))
			}
		}

		return dst, nil
	}
	for r, k := range x.codes {
		if member[k>>6]&(1<<(k&63)) != 0 {
			dst = append(dst, uint32(r))
		}
	}

	return dst, nil
}

// FilterRowsByGroupBitmap keeps in rows every row r whose group ID is set in
// member. When member is all-zero, it returns rows[:0] without loading codes.
func (x *WordIndex) FilterRowsByGroupBitmap(member vec.Bitmap, rows []uint32) ([]uint32, error) {
	if x.groups == 0 || len(member) < vec.BitmapWords(x.groups) {
		return rows, ErrCorrupt
	}
	member = member[:vec.BitmapWords(x.groups)]
	anySet := false
	for _, w := range member {
		if w != 0 {
			anySet = true

			break
		}
	}
	if !anySet {
		return rows[:0], nil
	}
	if err := x.ensureGroupCodes(); err != nil {
		return rows, err
	}
	codes := x.codes
	n := 0
	if len(member) == 1 {
		m0 := member[0]
		for _, r := range rows {
			if int(r) < len(codes) && (m0>>codes[r])&1 != 0 {
				rows[n] = r
				n++
			}
		}

		return rows[:n], nil
	}
	for _, r := range rows {
		if int(r) < len(codes) {
			k := codes[r]
			if member[k>>6]&(1<<(k&63)) != 0 {
				rows[n] = r
				n++
			}
		}
	}

	return rows[:n], nil
}

func (x *WordIndex) ensureListSections(ids []int, needCodes bool) error {
	needLists := false
	for _, i := range ids {
		if binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])>>14 != listSingle {
			needLists = true

			break
		}
	}
	if x.secCount == 0 {
		if needLists || (needCodes && x.groups != 0) {
			return x.loadLists()
		}

		return nil
	}
	if needLists {
		if err := x.buildSectionOffs(); err != nil {
			return err
		}
	}
	var needMask uint16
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
	wantCodes := needCodes && x.groups != 0 && !x.codesLoaded
	x.adviseSections(needMask, wantCodes)
	for m := needMask; m != 0; m &= m - 1 {
		if err := x.loadListSection(bits.TrailingZeros16(m)); err != nil {
			return err
		}
	}
	if wantCodes {
		return x.loadGroupCodes()
	}

	return nil
}

func (x *WordIndex) ensureRangeSections(lo, hi int, needCodes bool) error {
	needLists := false
	for i := lo; i < hi; i++ {
		if binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])>>14 != listSingle {
			needLists = true

			break
		}
	}
	if x.secCount == 0 {
		if needLists || (needCodes && x.groups != 0) {
			return x.loadLists()
		}

		return nil
	}
	if needLists {
		if err := x.buildSectionOffs(); err != nil {
			return err
		}
	}
	var needMask uint16
	for i := lo; i < hi; i++ {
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
	wantCodes := needCodes && x.groups != 0 && !x.codesLoaded
	x.adviseSections(needMask, wantCodes)
	for m := needMask; m != 0; m &= m - 1 {
		if err := x.loadListSection(bits.TrailingZeros16(m)); err != nil {
			return err
		}
	}
	if wantCodes {
		return x.loadGroupCodes()
	}

	return nil
}
