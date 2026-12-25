package lxidx

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type rgFilterSpec struct {
	colID    uint32
	kind     uint8
	flags    uint8
	isNgram  bool
	keys     []uint64
	spillOff int64 // >= 0 when keys live in RowGroupWriter.keySpill
	keyCount int
}

type rgVBlockState struct {
	rgRowOff uint32
	fileOff  uint64
	rows     uint32
	minTime  int64
	maxTime  int64
	hasTimes bool
	timeRec  []byte

	colStats       []VBlockColStat
	ownStringSpecs []rgFilterSpec
	ownNgramSpecs  []rgFilterSpec
	sharedTokKeys  []uint64
	sharedNgram    []uint64
	sharedChars    tokenfilter.ByteMask
	sharedOverflow bool
	numTokKeys     []uint64
	numOverflow    bool
	blockRanges    [][2]uint64
	stagedWords    []stagedWordIndex
	wordColIDs     []uint32
}

// RowGroupWriter streams one Parquet RowGroup column-by-column into Writer
// without buffering more than one column's single virtual block in memory.
type RowGroupWriter struct {
	w            *Writer
	rgIdx        uint32
	totalRows    uint32
	baseVBIdx    int
	vbs          []rgVBlockState
	keySpill     *os.File
	keySpillPath string
	keySpillSize int64
	ramBytes     int64
	finished     bool
}

// BeginRowGroup starts streaming a single Parquet RowGroup of totalRows rows
// sliced into non-straddling virtual blocks of up to opts.VBlockRows rows.
func (w *Writer) BeginRowGroup(rgIdx uint32, totalRows uint32) (*RowGroupWriter, error) {
	if w.closed {
		return nil, fmt.Errorf("%w: writer closed", ErrInvalidConfig)
	}
	if totalRows == 0 {
		return nil, fmt.Errorf("%w: empty row group %d", ErrInvalidConfig, rgIdx)
	}
	if w.hasVBlocks && rgIdx <= w.lastRG {
		return nil, fmt.Errorf("%w: RowGroupIdx %d must exceed previous %d", ErrInvalidConfig, rgIdx, w.lastRG)
	}

	vbRows := w.opts.VBlockRows
	numVBs := int((uint64(totalRows) + uint64(vbRows) - 1) / uint64(vbRows))
	vbs := make([]rgVBlockState, numVBs)
	var rgOff uint32
	fileOff := w.totalRows
	for i := range numVBs {
		rem := totalRows - rgOff
		n := min(rem, vbRows)
		vbs[i] = rgVBlockState{
			rgRowOff: rgOff,
			fileOff:  fileOff,
			rows:     n,
		}
		rgOff += n
		fileOff += uint64(n)
	}

	rgw := &RowGroupWriter{
		w:         w,
		rgIdx:     rgIdx,
		totalRows: totalRows,
		baseVBIdx: len(w.vblocks),
		vbs:       vbs,
	}
	if err := rgw.chargeRAM(int64(numVBs) * 256); err != nil {
		return nil, err
	}

	return rgw, nil
}

// NumVBlocks returns the number of non-straddling virtual blocks in this RowGroup.
func (g *RowGroupWriter) NumVBlocks() int { return len(g.vbs) }

// VBlockRows returns the row count of virtual block vbInRG.
func (g *RowGroupWriter) VBlockRows(vbInRG int) uint32 { return g.vbs[vbInRG].rows }

// Abort discards buffered RowGroup state and removes any temporary key spill file.
func (g *RowGroupWriter) Abort() {
	if g.finished {
		return
	}
	g.finished = true
	g.cleanup()
}

func (g *RowGroupWriter) cleanup() {
	if g.keySpill != nil {
		_ = g.keySpill.Close()
		g.keySpill = nil
	}
	if g.keySpillPath != "" {
		_ = os.Remove(g.keySpillPath)
		g.keySpillPath = ""
	}
	g.keySpillSize = 0
	if g.w != nil {
		g.w.rgRAMBytes -= g.ramBytes
		if g.w.rgRAMBytes < 0 {
			g.w.rgRAMBytes = 0
		}
		g.ramBytes = 0
		_ = g.w.updateMemAccount()
	}
}

func (g *RowGroupWriter) chargeRAM(delta int64) error {
	if delta == 0 {
		return nil
	}
	g.ramBytes += delta
	g.w.rgRAMBytes += delta

	return g.w.updateMemAccount()
}

func (g *RowGroupWriter) storeFilterSpec(colID uint32, kind, flags uint8, isNgram bool, keys []uint64) (rgFilterSpec, error) {
	keyBytes := int64(len(keys)) * 8
	spillCap := g.w.opts.SpillThresholdBytes
	if spillCap > 0 && g.ramBytes+keyBytes > spillCap {
		if g.keySpill == nil {
			f, err := os.CreateTemp(g.w.opts.SpillDir, "lxidx-rgkeys-*.tmp")
			if err != nil {
				return rgFilterSpec{}, err
			}
			g.keySpill = f
			g.keySpillPath = f.Name()
		}
		off := g.keySpillSize
		var buf [4096]byte
		i := 0
		for i < len(keys) {
			n := min(len(keys)-i, len(buf)/8)
			for k := range n {
				binary.LittleEndian.PutUint64(buf[k*8:], keys[i+k])
			}
			if err := writeAll(g.keySpill, buf[:n*8]); err != nil {
				return rgFilterSpec{}, err
			}
			i += n
		}
		g.keySpillSize += keyBytes

		return rgFilterSpec{
			colID:    colID,
			kind:     kind,
			flags:    flags,
			isNgram:  isNgram,
			spillOff: off,
			keyCount: len(keys),
		}, nil
	}

	if err := g.chargeRAM(keyBytes + 48); err != nil {
		return rgFilterSpec{}, err
	}

	return rgFilterSpec{
		colID:    colID,
		kind:     kind,
		flags:    flags,
		isNgram:  isNgram,
		keys:     slices.Clone(keys),
		spillOff: -1,
		keyCount: len(keys),
	}, nil
}

func (g *RowGroupWriter) loadFilterKeys(sp *rgFilterSpec) ([]uint64, error) {
	if sp.spillOff < 0 {
		return sp.keys, nil
	}
	raw := make([]byte, sp.keyCount*8)
	if _, err := g.keySpill.ReadAt(raw, sp.spillOff); err != nil {
		return nil, err
	}
	keys := make([]uint64, sp.keyCount)
	for i := range keys {
		keys[i] = binary.LittleEndian.Uint64(raw[i*8:])
	}

	return keys, nil
}

// SetVBlockTimes records the per-row UTC nanosecond timestamps for virtual block vbInRG.
func (g *RowGroupWriter) SetVBlockTimes(vbInRG int, times []int64) error {
	if g.finished {
		return fmt.Errorf("%w: row group writer finished", ErrInvalidConfig)
	}
	if vbInRG < 0 || vbInRG >= len(g.vbs) {
		return fmt.Errorf("%w: vblock index %d out of range", ErrInvalidConfig, vbInRG)
	}
	vb := &g.vbs[vbInRG]
	if len(times) == 0 {
		return nil
	}
	if len(times) > int(vb.rows) {
		return fmt.Errorf("%w: len(times)=%d > vblock rows %d", ErrInvalidConfig, len(times), vb.rows)
	}
	minT, maxT := times[0], times[0]
	for _, t := range times[1:] {
		if t < minT {
			minT = t
		}
		if t > maxT {
			maxT = t
		}
	}
	vb.minTime = minT
	vb.maxTime = maxT
	vb.hasTimes = true
	if !g.w.opts.NoTimeCounts {
		rec := part.EncodeTimeCounts(nil, times, minT, maxT, &g.w.timeScratch)
		vb.timeRec = rec
		if len(rec) > 0 {
			g.w.headerFlags |= FlagHasTimeCounts
			if err := g.chargeRAM(int64(len(rec))); err != nil {
				return err
			}
		}
	}

	return nil
}

// AddColumnVBlock indexes one column's decoded values for virtual block vbInRG
// immediately so the caller can reuse its column decode buffer for the next vblock.
func (g *RowGroupWriter) AddColumnVBlock(vbInRG int, vc VBlockColumn) error {
	if g.finished {
		return fmt.Errorf("%w: row group writer finished", ErrInvalidConfig)
	}
	if vbInRG < 0 || vbInRG >= len(g.vbs) {
		return fmt.Errorf("%w: vblock index %d out of range", ErrInvalidConfig, vbInRG)
	}
	w := g.w
	if int(vc.ColID) >= len(w.cols) {
		return fmt.Errorf("%w: unknown ColID %d", ErrInvalidConfig, vc.ColID)
	}
	vb := &g.vbs[vbInRG]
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
		if err := g.indexStringCol(vbInRG, vb, desc, &vc, &st); err != nil {
			return err
		}
	case vec.KindInt:
		if err := g.indexIntCol(vb, desc, &vc, &st); err != nil {
			return err
		}
	case vec.KindFloat:
		if err := g.indexFloatCol(vb, desc, &vc, &st); err != nil {
			return err
		}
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

	vb.colStats = append(vb.colStats, st)

	return g.chargeRAM(96)
}

func (g *RowGroupWriter) indexStringCol(
	vbInRG int,
	vb *rgVBlockState,
	desc *ColumnDesc,
	vc *VBlockColumn,
	st *VBlockColStat,
) error {
	if len(vc.DictCodes) > 0 && len(vc.DictOffs) >= 2 {
		return g.indexDictStringCol(vbInRG, vb, desc, vc, st)
	}
	w := g.w
	n := vc.stringCount()
	if n == 0 {
		return nil
	}
	if len(vc.StringRows) > 0 && len(vc.StringRows) != n {
		return fmt.Errorf("%w: len(StringRows)=%d != string count %d", ErrInvalidConfig, len(vc.StringRows), n)
	}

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
	if allSame && vc.NullCount == 0 && n == int(vb.rows) {
		st.Flags |= StatHasConst
		off := len(w.constArena)
		w.constArena = append(w.constArena, firstVal...)
		st.ConstVal = w.constArena[off:]
	}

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

	w.ownToks.Reset()
	if wantNgrams {
		w.ownNgrams.Reset(part.MaxColumnNgrams)
	}

	if isOwn {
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
				if uint32(row) >= vb.rows {
					return fmt.Errorf("%w: StringRows[%d]=%d >= vblock rows %d", ErrInvalidConfig, i, row, vb.rows)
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
			sp, err := g.storeFilterSpec(vc.ColID, uint8(vec.KindString), part.FilterPrefix4, false, keys)
			if err != nil {
				return err
			}
			vb.ownStringSpecs = append(vb.ownStringSpecs, sp)
		}
		if wantNgrams {
			if w.ownNgrams.Overflowed() {
				ck := w.ownNgrams.Chars().AppendHashes(nil)
				if len(ck) > 0 {
					w.headerFlags |= FlagHasNgramFilters
					sp, err := g.storeFilterSpec(vc.ColID, uint8(vec.KindString), part.FilterNgram|part.FilterCharsOnly, true, ck)
					if err != nil {
						return err
					}
					vb.ownNgramSpecs = append(vb.ownNgramSpecs, sp)
				}
			} else if nk := w.ownNgrams.Keys(); len(nk) > 0 {
				w.headerFlags |= FlagHasNgramFilters
				sp, err := g.storeFilterSpec(vc.ColID, uint8(vec.KindString), part.FilterNgram, true, nk)
				if err != nil {
					return err
				}
				vb.ownNgramSpecs = append(vb.ownNgramSpecs, sp)
			}
		}
		if wantWords {
			postings := w.wc.buildPostings()
			if len(postings) > 0 {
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
						Universe:    int(vb.rows),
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
						sw, err := w.makeStagedWord(g.baseVBIdx+vbInRG, -1, dir, lists, kept)
						if err != nil {
							return err
						}
						vb.stagedWords = append(vb.stagedWords, sw)
						vb.wordColIDs = append(vb.wordColIDs, vc.ColID)
					}
				}
			}
		}

		return nil
	}

	// Small string column: deduplicate tokens and n-grams using the single
	// per-worker collectors, then merge compactly into vb's shared lists.
	for i := range n {
		v := vc.stringAt(i)
		if len(v) == 0 {
			continue
		}
		w.hashBuf = tokenfilter.AppendHashesWithPrefixes(w.hashBuf[:0], v)
		w.ownToks.Add(w.hashBuf)
		if wantNgrams {
			w.ownNgrams.AddText(v)
		}
	}
	if keys := w.ownToks.Keys(); len(keys) > 0 {
		vb.sharedTokKeys = append(vb.sharedTokKeys, keys...)
		if err := g.chargeRAM(int64(len(keys)) * 8); err != nil {
			return err
		}
	}
	if wantNgrams {
		vb.sharedChars.Merge(w.ownNgrams.Chars())
		if w.ownNgrams.Overflowed() {
			vb.sharedOverflow = true
			if len(vb.sharedNgram) > 0 {
				g.ramBytes -= int64(len(vb.sharedNgram)) * 8
				g.w.rgRAMBytes -= int64(len(vb.sharedNgram)) * 8
				vb.sharedNgram = nil
			}
		} else if !vb.sharedOverflow {
			if nk := w.ownNgrams.Keys(); len(nk) > 0 {
				if len(vb.sharedNgram)+len(nk) > part.MaxColumnNgrams {
					vb.sharedOverflow = true
					if len(vb.sharedNgram) > 0 {
						g.ramBytes -= int64(len(vb.sharedNgram)) * 8
						g.w.rgRAMBytes -= int64(len(vb.sharedNgram)) * 8
						vb.sharedNgram = nil
					}
				} else {
					vb.sharedNgram = append(vb.sharedNgram, nk...)
					if err := g.chargeRAM(int64(len(nk)) * 8); err != nil {
						return err
					}
				}
			}
		}
	}

	return nil
}

// indexDictStringCol processes dictionary-encoded string columns in O(numDict)
// for tokenization, 4-gram collection, and low-cardinality Counts, avoiding
// repeated hashing and byte copying across 16,384 rows.
func (g *RowGroupWriter) indexDictStringCol(
	vbInRG int,
	vb *rgVBlockState,
	desc *ColumnDesc,
	vc *VBlockColumn,
	st *VBlockColStat,
) error {
	w := g.w
	n := len(vc.DictCodes)
	numDict := len(vc.DictOffs) - 1
	if n == 0 || numDict <= 0 {
		return nil
	}
	if len(vc.StringRows) > 0 && len(vc.StringRows) != n {
		return fmt.Errorf("%w: len(StringRows)=%d != dict code count %d", ErrInvalidConfig, len(vc.StringRows), n)
	}

	if cap(w.dictCountsBuf) < numDict {
		w.dictCountsBuf = make([]uint32, numDict)
	} else {
		w.dictCountsBuf = w.dictCountsBuf[:numDict]
		clear(w.dictCountsBuf)
	}
	counts := w.dictCountsBuf
	for _, code := range vc.DictCodes {
		if uint32(code) < uint32(numDict) {
			counts[code]++
		}
	}

	totalBytes := 0
	distinctBytes := 0
	distinctUsed := 0
	onlyCode := -1
	for d, cnt := range counts {
		if cnt == 0 {
			continue
		}
		distinctUsed++
		onlyCode = d
		valLen := int(vc.DictOffs[d+1] - vc.DictOffs[d])
		distinctBytes += valLen
		totalBytes += valLen * int(cnt)
	}

	if distinctUsed == 1 && !vc.HasConst && vc.NullCount == 0 && n == int(vb.rows) {
		val := vc.DictData[vc.DictOffs[onlyCode]:vc.DictOffs[onlyCode+1]]
		st.Flags |= StatHasConst
		off := len(w.constArena)
		w.constArena = append(w.constArena, val...)
		st.ConstVal = w.constArena[off:]
	}

	// File-level low-cardinality Counts in O(numDict) map updates instead of O(N).
	if !w.opts.NoCounts {
		ct := &w.counts[vc.ColID]
		if !ct.off {
			if distinctUsed > part.MaxCounted || distinctBytes > part.MaxCountedBytes {
				ct.disable()
			} else {
				for d, cnt := range counts {
					if cnt == 0 {
						continue
					}
					if ct.off {
						break
					}
					w.addCount(ct, vc.DictData[vc.DictOffs[d]:vc.DictOffs[d+1]], uint64(cnt))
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

	w.ownToks.Reset()
	if wantNgrams {
		w.ownNgrams.Reset(part.MaxColumnNgrams)
	}

	if isOwn {
		if wantWords {
			w.wc.reset(totalBytes)
			if cap(w.dictWordStart) < numDict {
				w.dictWordStart = make([]uint32, numDict)
				w.dictWordEnd = make([]uint32, numDict)
			} else {
				w.dictWordStart = w.dictWordStart[:numDict]
				w.dictWordEnd = w.dictWordEnd[:numDict]
			}
			w.dictWordIDs = w.dictWordIDs[:0]

			// Tokenize and register each used dictionary entry ONCE (O(D)).
			for d, cnt := range counts {
				if cnt == 0 {
					w.dictWordStart[d], w.dictWordEnd[d] = 0, 0
					continue
				}
				v := vc.DictData[vc.DictOffs[d]:vc.DictOffs[d+1]]
				start := uint32(len(w.dictWordIDs))
				if len(v) > 0 {
					w.hashBuf, w.spanBuf = tokenfilter.AppendHashesSpans(w.hashBuf[:0], w.spanBuf[:0], v)
					var ng *tokenfilter.NgramCollector
					if wantNgrams {
						ng = &w.ownNgrams
					}
					w.dictWordIDs = w.wc.registerDictEntry(v, w.hashBuf, w.spanBuf, ng, w.dictWordIDs)
					w.ownToks.Add(w.hashBuf)
					if len(w.spanBuf) != 2*len(w.hashBuf) {
						w.hashBuf = tokenfilter.AppendHashesWithPrefixes(w.hashBuf[:0], v)
						w.ownToks.Add(w.hashBuf)
					}
				}
				w.dictWordStart[d] = start
				w.dictWordEnd[d] = uint32(len(w.dictWordIDs))
			}

			// Emit postings directly from pre-resolved dictionary word IDs (zero rehashing/folding!).
			dictStart := w.dictWordStart
			dictEnd := w.dictWordEnd
			wordIDs := w.dictWordIDs
			wordCounts := w.wc.wordCounts
			wordLastRow := w.wc.wordLastRow
			if len(vc.StringRows) == 0 {
				for i, code := range vc.DictCodes {
					s, e := dictStart[code], dictEnd[code]
					if s == e {
						continue
					}
					row := uint16(i)
					for k := s; k < e; k++ {
						wIdx := wordIDs[k]
						if wordLastRow[wIdx] == int32(row) {
							continue
						}
						wordLastRow[wIdx] = int32(row)
						wordCounts[wIdx]++
						w.wc.pairs = append(w.wc.pairs, uint64(wIdx)<<16|uint64(row))
					}
				}
			} else {
				for i, code := range vc.DictCodes {
					s, e := dictStart[code], dictEnd[code]
					if s == e {
						continue
					}
					row := vc.StringRows[i]
					if uint32(row) >= vb.rows {
						return fmt.Errorf("%w: StringRows[%d]=%d >= vblock rows %d", ErrInvalidConfig, i, row, vb.rows)
					}
					for k := s; k < e; k++ {
						wIdx := wordIDs[k]
						if wordLastRow[wIdx] == int32(row) {
							continue
						}
						wordLastRow[wIdx] = int32(row)
						wordCounts[wIdx]++
						w.wc.pairs = append(w.wc.pairs, uint64(wIdx)<<16|uint64(row))
					}
				}
			}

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
		} else {
			for d, cnt := range counts {
				if cnt == 0 {
					continue
				}
				v := vc.DictData[vc.DictOffs[d]:vc.DictOffs[d+1]]
				if len(v) == 0 {
					continue
				}
				w.hashBuf = tokenfilter.AppendHashesWithPrefixes(w.hashBuf[:0], v)
				w.ownToks.Add(w.hashBuf)
				if wantNgrams {
					w.ownNgrams.AddText(v)
				}
			}
		}

		if keys := w.ownToks.Keys(); len(keys) > 0 {
			sp, err := g.storeFilterSpec(vc.ColID, uint8(vec.KindString), part.FilterPrefix4, false, keys)
			if err != nil {
				return err
			}
			vb.ownStringSpecs = append(vb.ownStringSpecs, sp)
		}
		if wantNgrams {
			if w.ownNgrams.Overflowed() {
				ck := w.ownNgrams.Chars().AppendHashes(nil)
				if len(ck) > 0 {
					w.headerFlags |= FlagHasNgramFilters
					sp, err := g.storeFilterSpec(vc.ColID, uint8(vec.KindString), part.FilterNgram|part.FilterCharsOnly, true, ck)
					if err != nil {
						return err
					}
					vb.ownNgramSpecs = append(vb.ownNgramSpecs, sp)
				}
			} else if nk := w.ownNgrams.Keys(); len(nk) > 0 {
				w.headerFlags |= FlagHasNgramFilters
				sp, err := g.storeFilterSpec(vc.ColID, uint8(vec.KindString), part.FilterNgram, true, nk)
				if err != nil {
					return err
				}
				vb.ownNgramSpecs = append(vb.ownNgramSpecs, sp)
			}
		}
		if wantWords {
			postings := w.wc.buildPostings()
			if len(postings) > 0 {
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
						Universe:    int(vb.rows),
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
						sw, err := w.makeStagedWord(g.baseVBIdx+vbInRG, -1, dir, lists, kept)
						if err != nil {
							return err
						}
						vb.stagedWords = append(vb.stagedWords, sw)
						vb.wordColIDs = append(vb.wordColIDs, vc.ColID)
					}
				}
			}
		}

		return nil
	}

	// Small dictionary string column: process each used dict entry ONCE (O(D)).
	for d, cnt := range counts {
		if cnt == 0 {
			continue
		}
		v := vc.DictData[vc.DictOffs[d]:vc.DictOffs[d+1]]
		if len(v) == 0 {
			continue
		}
		w.hashBuf = tokenfilter.AppendHashesWithPrefixes(w.hashBuf[:0], v)
		w.ownToks.Add(w.hashBuf)
		if wantNgrams {
			w.ownNgrams.AddText(v)
		}
	}
	if keys := w.ownToks.Keys(); len(keys) > 0 {
		vb.sharedTokKeys = append(vb.sharedTokKeys, keys...)
		if err := g.chargeRAM(int64(len(keys)) * 8); err != nil {
			return err
		}
	}
	if wantNgrams {
		vb.sharedChars.Merge(w.ownNgrams.Chars())
		if w.ownNgrams.Overflowed() {
			vb.sharedOverflow = true
			if len(vb.sharedNgram) > 0 {
				g.ramBytes -= int64(len(vb.sharedNgram)) * 8
				g.w.rgRAMBytes -= int64(len(vb.sharedNgram)) * 8
				vb.sharedNgram = nil
			}
		} else if !vb.sharedOverflow {
			if nk := w.ownNgrams.Keys(); len(nk) > 0 {
				if len(vb.sharedNgram)+len(nk) > part.MaxColumnNgrams {
					vb.sharedOverflow = true
					if len(vb.sharedNgram) > 0 {
						g.ramBytes -= int64(len(vb.sharedNgram)) * 8
						g.w.rgRAMBytes -= int64(len(vb.sharedNgram)) * 8
						vb.sharedNgram = nil
					}
				} else {
					vb.sharedNgram = append(vb.sharedNgram, nk...)
					if err := g.chargeRAM(int64(len(nk)) * 8); err != nil {
						return err
					}
				}
			}
		}
	}

	return nil
}

func (g *RowGroupWriter) indexIntCol(vb *rgVBlockState, desc *ColumnDesc, vc *VBlockColumn, st *VBlockColStat) error {
	w := g.w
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
		return nil
	}
	lo, hi, ok := part.IntAbsSpan(st.MinInt, st.MaxInt)
	if !ok {
		return nil
	}
	if desc.Path == part.TimePath && len(vc.Ints) >= 64 && (lo >= 1_000_000_000 || hi-lo <= 4*uint64(len(vc.Ints))) {
		vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

		return nil
	}
	if st.MinInt == st.MaxInt {
		if !vb.numOverflow && len(vb.numTokKeys) < part.MaxNumFilterTokens {
			vb.numTokKeys = append(vb.numTokKeys, tokenfilter.NumberHash(lo))
			return g.chargeRAM(8)
		}
		vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

		return nil
	}
	if vb.numOverflow {
		vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

		return nil
	}
	budget := part.MaxNumFilterTokens - len(vb.numTokKeys)
	if budget <= 0 {
		vb.numOverflow = true
		vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

		return nil
	}
	w.colNums.Reset()
	for _, v := range vc.Ints {
		a := part.AbsInt64(v)
		if a > part.MaxSearchNumber {
			continue
		}
		w.colNums.AddOne(tokenfilter.NumberHash(a))
		if len(w.colNums.Keys()) > budget {
			vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

			return nil
		}
	}
	keys := w.colNums.Keys()
	if len(keys) >= part.DenseRangeMin && hi-lo < 2*uint64(len(keys)) {
		vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

		return nil
	}
	vb.numTokKeys = append(vb.numTokKeys, keys...)

	return g.chargeRAM(int64(len(keys)) * 8)
}

func (g *RowGroupWriter) indexFloatCol(vb *rgVBlockState, desc *ColumnDesc, vc *VBlockColumn, st *VBlockColStat) error {
	w := g.w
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
		return nil
	}
	lo, hi, ok := part.FloatAbsSpan(st.MinFloat, st.MaxFloat)
	if !ok {
		return nil
	}
	if vb.numOverflow {
		vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

		return nil
	}
	budget := part.MaxNumFilterTokens - len(vb.numTokKeys)
	if budget <= 0 {
		vb.numOverflow = true
		vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

		return nil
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
			vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

			return nil
		}
	}
	keys := w.colNums.Keys()
	if len(keys) >= part.DenseRangeMin && hi-lo < 2*uint64(len(keys)) {
		vb.blockRanges = append(vb.blockRanges, [2]uint64{lo, hi})

		return nil
	}
	vb.numTokKeys = append(vb.numTokKeys, keys...)

	return g.chargeRAM(int64(len(keys)) * 8)
}

// Finish commits every virtual block in the RowGroup to Writer in canonical
// order and releases all transient RowGroup memory and spill files.
func (g *RowGroupWriter) Finish() error {
	if g.finished {
		return nil
	}
	g.finished = true
	defer g.cleanup()

	w := g.w
	for vbInRG := range g.vbs {
		vb := &g.vbs[vbInRG]
		vbIdx := len(w.vblocks)

		// Commit vblock geometry.
		w.hasVBlocks = true
		w.lastRG = g.rgIdx
		w.rgRowCursor = vb.rgRowOff + vb.rows
		if g.rgIdx > w.maxRGSeen {
			w.maxRGSeen = g.rgIdx
		}
		w.totalRows += uint64(vb.rows)

		// TimeCounts.
		if len(vb.timeRec) > 0 {
			w.timeCountsBuf = binary.AppendUvarint(w.timeCountsBuf, uint64(len(vb.timeRec)))
			w.timeCountsBuf = append(w.timeCountsBuf, vb.timeRec...)
		} else {
			w.timeCountsBuf = binary.AppendUvarint(w.timeCountsBuf, 0)
		}

		// Sort column stats ascending by ColID and link staged WordIndexes.
		if len(vb.colStats) > 1 {
			slices.SortFunc(vb.colStats, func(a, b VBlockColStat) int {
				return cmp.Compare(a.ColID, b.ColID)
			})
		}
		colStatsStart := uint32(len(w.colStats))
		w.colStats = append(w.colStats, vb.colStats...)
		if len(vb.stagedWords) > 0 {
			// Ensure staged words are ordered by ascending ColID to match AddVBlock.
			order := make([]int, len(vb.stagedWords))
			for i := range order {
				order[i] = i
			}
			slices.SortFunc(order, func(a, b int) int {
				return cmp.Compare(vb.wordColIDs[a], vb.wordColIDs[b])
			})
			for _, idx := range order {
				colID := vb.wordColIDs[idx]
				statIdx := -1
				for s := int(colStatsStart); s < len(w.colStats); s++ {
					if w.colStats[s].ColID == colID {
						statIdx = s
						break
					}
				}
				if statIdx >= 0 {
					sw := vb.stagedWords[idx]
					sw.vblockIdx = vbIdx
					sw.colStatIdx = statIdx
					w.stagedWords = append(w.stagedWords, sw)
				}
			}
		}

		// NumRanges.
		vb.blockRanges = part.MergeNumRanges(vb.blockRanges)
		w.numRangesBuf = part.EncodeNumRanges(w.numRangesBuf, vb.blockRanges)

		// Emit filter specs in canonical LynxDB order:
		// 1. own string filters (ascending ColID)
		if len(vb.ownStringSpecs) > 1 {
			slices.SortFunc(vb.ownStringSpecs, func(a, b rgFilterSpec) int {
				return cmp.Compare(a.colID, b.colID)
			})
		}
		for i := range vb.ownStringSpecs {
			keys, err := g.loadFilterKeys(&vb.ownStringSpecs[i])
			if err != nil {
				return err
			}
			w.appendPendingFilter(pendingFilterSpec{
				vblockIdx: vbIdx,
				colID:     vb.ownStringSpecs[i].colID,
				kind:      vb.ownStringSpecs[i].kind,
				flags:     vb.ownStringSpecs[i].flags,
				keys:      keys,
				isNgram:   false,
			})
		}

		// 2. shared string filter (deduplicated)
		if len(vb.sharedTokKeys) > 0 {
			w.sharedToks.Reset()
			w.sharedToks.Add(vb.sharedTokKeys)
			if keys := w.sharedToks.Keys(); len(keys) > 0 {
				w.appendPendingFilter(pendingFilterSpec{
					vblockIdx: vbIdx,
					colID:     part.NoPath,
					kind:      0,
					flags:     part.FilterPrefix4,
					keys:      slices.Clone(keys),
				})
			}
		}

		// 3. numeric filter (deduplicated)
		if len(vb.numTokKeys) > 0 {
			w.numToks.Reset()
			w.numToks.Add(vb.numTokKeys)
			if keys := w.numToks.Keys(); len(keys) > 0 {
				w.headerFlags |= FlagHasNumericFilters
				w.appendPendingFilter(pendingFilterSpec{
					vblockIdx: vbIdx,
					colID:     part.NoPath,
					kind:      uint8(vec.KindInt),
					flags:     0,
					keys:      slices.Clone(keys),
				})
			}
		}

		// 4. own n-gram filters (ascending ColID)
		if !w.opts.NoNgramFilter && !w.droppedNgrams {
			if len(vb.ownNgramSpecs) > 1 {
				slices.SortFunc(vb.ownNgramSpecs, func(a, b rgFilterSpec) int {
					return cmp.Compare(a.colID, b.colID)
				})
			}
			for i := range vb.ownNgramSpecs {
				keys, err := g.loadFilterKeys(&vb.ownNgramSpecs[i])
				if err != nil {
					return err
				}
				w.appendPendingFilter(pendingFilterSpec{
					vblockIdx: vbIdx,
					colID:     vb.ownNgramSpecs[i].colID,
					kind:      vb.ownNgramSpecs[i].kind,
					flags:     vb.ownNgramSpecs[i].flags,
					keys:      keys,
					isNgram:   true,
				})
			}

			// 5. shared n-gram / char-only filter
			if vb.sharedOverflow {
				ck := vb.sharedChars.AppendHashes(nil)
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
			} else if len(vb.sharedNgram) > 0 {
				w.ownToks.Reset()
				w.ownToks.Add(vb.sharedNgram)
				if nk := w.ownToks.Keys(); len(nk) > 0 {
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
		}

		w.vblocks = append(w.vblocks, VBlockEntry{
			RowGroupIdx:     g.rgIdx,
			RGRowOffset:     vb.rgRowOff,
			FileRowOffset:   vb.fileOff,
			Rows:            vb.rows,
			MinTime:         vb.minTime,
			MaxTime:         vb.maxTime,
			FilterGroupIdx:  NoGroupIdx,
			WordDirGroupIdx: NoGroupIdx,
			FirstFilterIdx:  0,
			ColStatsOff:     colStatsStart,
		})
		if w.pendingVBCount == 0 {
			w.pendingVBStart = vbIdx
		}
		w.pendingVBCount++

		// Release per-vblock slices immediately to keep peak heap flat.
		*vb = rgVBlockState{}

		if w.shouldFlushFilterGroup() {
			if err := w.flushFilterGroup(); err != nil {
				return err
			}
		}
	}

	return w.updateMemAccount()
}
