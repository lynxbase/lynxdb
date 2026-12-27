package part

import (
	"encoding/binary"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// partIntSumsVersion is the format version byte of SEC_PART_INT_SUMS.
	partIntSumsVersion = 1
	// footerIntSumsZstdMin is the raw byte threshold for Zstd-compressing
	// SEC_PART_INT_SUMS in the TLV footer.
	footerIntSumsZstdMin = 1024

	intSumsFlagAllDense byte = 1 << 0
	intSumsFlagHasHi    byte = 1 << 1
)

// PartIntSums holds exact signed 128-bit integer sums and non-null value counts
// for one KindInt column across a part and per block.
type PartIntSums struct {
	TotalSum    vec.Int128
	TotalCount  uint64
	BlockSums   []vec.Int128
	BlockCounts []uint32
}

// mulInt64ToInt128 computes v * count as an exact signed 128-bit integer.
func mulInt64ToInt128(v int64, count uint64) vec.Int128 {
	if v == 0 || count == 0 {
		return vec.Int128{}
	}
	if v > 0 {
		hi, lo := bits.Mul64(uint64(v), count)

		return vec.Int128{Lo: lo, Hi: int64(hi)}
	}
	// Two's complement negation handles math.MinInt64 without overflow:
	// uint64(-math.MinInt64) == 1 << 63.
	mag := uint64(-v)
	hi, lo := bits.Mul64(mag, count)
	negLo, borrow := bits.Sub64(0, lo, 0)
	negHi := -int64(hi) - int64(borrow)

	return vec.Int128{Lo: negLo, Hi: negHi}
}

type intSumsBlockRec struct {
	block uint32
	count uint32
	sum   vec.Int128
}

type intSumsColBuilder struct {
	blocks       []intSumsBlockRec
	lastBlock    int32
	disqualified bool
}

type intSumsBuffers struct {
	cols []intSumsColBuilder
}

func (b *intSumsBuffers) reset() {
	for i := range b.cols {
		c := &b.cols[i]
		c.blocks = c.blocks[:0]
		c.lastBlock = -1
		c.disqualified = false
	}
	b.cols = b.cols[:0]
}

func (b *intSumsBuffers) held() int {
	n := cap(b.cols) * 32
	for i := range b.cols {
		n += cap(b.cols[i].blocks) * 24
	}

	return n
}

func (b *intSumsBuffers) ensure(pathID uint32) *intSumsColBuilder {
	if int(pathID) >= len(b.cols) {
		old := len(b.cols)
		need := int(pathID) + 1
		if cap(b.cols) < need {
			grown := make([]intSumsColBuilder, need, max(need, cap(b.cols)*2))
			copy(grown, b.cols)
			b.cols = grown
		} else {
			b.cols = b.cols[:need]
		}
		for i := old; i < need; i++ {
			b.cols[i].blocks = b.cols[i].blocks[:0]
			b.cols[i].lastBlock = -1
			b.cols[i].disqualified = false
		}
	}

	return &b.cols[pathID]
}

func (b *intSumsBuffers) record(pathID uint32, blockIdx int32, sum vec.Int128, count uint32) {
	c := b.ensure(pathID)
	if c.disqualified || c.lastBlock == blockIdx {
		return
	}
	c.lastBlock = blockIdx
	c.blocks = append(c.blocks, intSumsBlockRec{
		block: uint32(blockIdx),
		count: count,
		sum:   sum,
	})
}

func (b *intSumsBuffers) disqualify(pathID uint32) {
	c := b.ensure(pathID)
	c.disqualified = true
	c.blocks = c.blocks[:0]
}

// recordBatchIntSums records per-block integer sums from w.ents for blockIdx.
// w.ents must already be sorted by (pathID, kind) so the first KindInt entry
// per path matches Block.Column lookups (including path 0 row timestamps).
func (w *Writer) recordBatchIntSums(blockIdx int32) {
	for i := range w.ents {
		ent := &w.ents[i]
		if ent.kind != vec.KindInt {
			continue
		}
		w.intSums.record(ent.pathID, blockIdx, ent.sumI, uint32(ent.count))
	}
}

// copyBlockIntSums preserves per-block integer sums when copying block srcBlock
// of src without decoding chunks. Must be called before ents pathIDs are rewritten.
func (w *Writer) copyBlockIntSums(src *Part, srcBlock int, dstBlock int32, ents, stats []byte, pathMap []uint32) error {
	hasSrc := src.HasPartIntSums()
	hasDirLen := src.compatFlags&CompatIndexDirLen != 0
	groupWI := src.hasGroupWordIndex()

	for at := 0; at < len(ents); at += dirEntrySize {
		if vec.Kind(ents[at+4]) != vec.KindInt {
			continue
		}
		srcID := binary.LittleEndian.Uint32(ents[at:])
		if uint64(srcID) >= uint64(len(pathMap)) {
			return ErrCorrupt
		}
		dstID := pathMap[srcID]
		if dstID == noPath {
			dstID = w.pathID(src.paths[srcID])
			pathMap[srcID] = dstID
		}
		count := binary.LittleEndian.Uint32(ents[at+8:])
		if hasSrc {
			pis, err := src.PartIntSums(srcID)
			if err != nil {
				return err
			}
			if pis != nil && srcBlock < len(pis.BlockSums) && pis.BlockCounts[srcBlock] == count {
				w.intSums.record(dstID, dstBlock, pis.BlockSums[srcBlock], count)

				continue
			}
		}
		if ents[at+5] == encConst {
			ref := ColumnRef{
				Kind:     vec.KindInt,
				enc:      encConst,
				flags:    ents[at+6],
				extFlags: ents[at+7],
				length:   binary.LittleEndian.Uint32(ents[at+16:]),
			}
			readStats(stats, binary.LittleEndian.Uint32(ents[at+24:]), &ref, hasDirLen, groupWI)
			if ref.bad {
				return ErrCorrupt
			}
			w.intSums.record(dstID, dstBlock, mulInt64ToInt128(ref.MinInt, uint64(count)), count)

			continue
		}
		w.intSums.disqualify(dstID)
	}

	return nil
}

// partIntSumsFooter encodes SEC_PART_INT_SUMS for all non-disqualified KindInt
// columns in the part. Returns nil when no blocks or no eligible columns exist.
func (w *Writer) partIntSumsFooter() []byte {
	nBlocks := len(w.index) / indexEntrySize
	if nBlocks == 0 {
		return nil
	}
	colCount := 0
	for i := range w.intSums.cols {
		c := &w.intSums.cols[i]
		if !c.disqualified && len(c.blocks) > 0 {
			colCount++
		}
	}
	if colCount == 0 {
		return nil
	}

	out := make([]byte, 0, 16+colCount*(16+nBlocks*4))
	out = append(out, partIntSumsVersion)
	out = binary.AppendUvarint(out, uint64(colCount))

	for pid := range w.intSums.cols {
		c := &w.intSums.cols[pid]
		if c.disqualified || len(c.blocks) == 0 {
			continue
		}

		var totalSum vec.Int128
		var totalCount uint64
		allDense := len(c.blocks) == nBlocks
		hasHi := false

		for bi, rec := range c.blocks {
			totalSum.Add(rec.sum)
			totalCount += uint64(rec.count)
			if allDense {
				bRows := binary.LittleEndian.Uint32(w.index[int(rec.block)*indexEntrySize:])
				if int(rec.block) != bi || rec.count != bRows {
					allDense = false
				}
			}
			if rec.count > 0 && rec.sum.Hi != int64(rec.sum.Lo)>>63 {
				hasHi = true
			}
		}

		var flags byte
		if allDense {
			flags |= intSumsFlagAllDense
		}
		if hasHi {
			flags |= intSumsFlagHasHi
		}

		out = binary.AppendUvarint(out, uint64(pid))
		out = append(out, flags)
		out = binary.AppendUvarint(out, totalCount)
		out = binary.AppendUvarint(out, zigzag(int64(totalSum.Lo)))
		out = binary.AppendUvarint(out, zigzag(totalSum.Hi))

		if !allDense {
			ri := 0
			for blk := range nBlocks {
				var cnt uint32
				if ri < len(c.blocks) && int(c.blocks[ri].block) == blk {
					cnt = c.blocks[ri].count
					ri++
				}
				out = binary.AppendUvarint(out, uint64(cnt))
			}
		}

		for _, rec := range c.blocks {
			if rec.count == 0 {
				continue
			}
			out = binary.AppendUvarint(out, zigzag(int64(rec.sum.Lo)))
			if hasHi {
				hiDelta := rec.sum.Hi - (int64(rec.sum.Lo) >> 63)
				out = binary.AppendUvarint(out, zigzag(hiDelta))
			}
		}
	}

	return out
}

// HasPartIntSums reports whether the part carries SEC_PART_INT_SUMS.
func (p *Part) HasPartIntSums() bool {
	return p.intSumsRaw != nil
}

// PartIntSums returns the part-wide and per-block exact 128-bit integer sums
// for pathID, lazily decoding SEC_PART_INT_SUMS on first call. Returns
// (nil, nil) when the part has no SEC_PART_INT_SUMS or pathID is not covered.
func (p *Part) PartIntSums(pathID uint32) (*PartIntSums, error) {
	if p.intSumsRaw == nil {
		return nil, nil
	}
	if err := p.ensureIntSums(); err != nil {
		return nil, err
	}

	return p.intSums[pathID], nil
}

func (p *Part) ensureIntSums() error {
	p.intSumsOnce.Do(func() {
		raw := p.intSumsRaw
		var reserved int64
		if p.intSumsZstd {
			if uint64(p.intSumsRawLen) > maxFooterSectionBytes {
				p.intSumsErr = ErrCorrupt

				return
			}
			if p.memBudget != nil {
				if err := p.memBudget.Reserve(int64(p.intSumsRawLen), "part.int_sums"); err != nil {
					p.intSumsErr = err

					return
				}
				reserved = int64(p.intSumsRawLen)
			}
			codecs()
			dec, err := decoder.DecodeAll(raw, make([]byte, 0, p.intSumsRawLen))
			if err != nil || uint32(len(dec)) != p.intSumsRawLen {
				if reserved > 0 {
					p.memBudget.Release(reserved)
				}
				p.intSumsErr = ErrCorrupt

				return
			}
			raw = dec
		}
		m, ok := p.decodePartIntSums(raw)
		if reserved > 0 {
			p.memBudget.Release(reserved)
		}
		if !ok {
			p.intSumsErr = ErrCorrupt

			return
		}
		p.intSums = m
	})

	return p.intSumsErr
}

func (p *Part) decodePartIntSums(payload []byte) (map[uint32]*PartIntSums, bool) {
	r := reader{buf: payload}
	ver := r.bytes(1)
	if r.bad || ver[0] != partIntSumsVersion {
		return nil, false
	}
	colCount := r.uvarint()
	if r.bad || colCount > uint64(len(p.paths)) {
		return nil, false
	}
	nBlocks := p.NumBlocks()
	out := make(map[uint32]*PartIntSums, colCount)

	for range colCount {
		pid := r.uvarint()
		fb := r.bytes(1)
		totalCount := r.uvarint()
		totalLo := unzigzag(r.uvarint())
		totalHi := unzigzag(r.uvarint())
		if r.bad || pid >= uint64(len(p.paths)) || totalCount > p.Rows {
			return nil, false
		}
		flags := fb[0]
		if flags&^(intSumsFlagAllDense|intSumsFlagHasHi) != 0 {
			return nil, false
		}
		if _, dup := out[uint32(pid)]; dup {
			return nil, false
		}

		allDense := flags&intSumsFlagAllDense != 0
		hasHi := flags&intSumsFlagHasHi != 0

		blockCounts := make([]uint32, nBlocks)
		var sumCounts uint64
		for blk := range nBlocks {
			bRows := binary.LittleEndian.Uint32(p.index[blk*indexEntrySize:])
			var cnt uint32
			if allDense {
				cnt = bRows
			} else {
				v := r.uvarint()
				if r.bad || v > uint64(bRows) {
					return nil, false
				}
				cnt = uint32(v)
			}
			blockCounts[blk] = cnt
			sumCounts += uint64(cnt)
		}
		if sumCounts != totalCount {
			return nil, false
		}

		blockSums := make([]vec.Int128, nBlocks)
		var runSum vec.Int128
		for blk := range nBlocks {
			if blockCounts[blk] == 0 {
				continue
			}
			lo := unzigzag(r.uvarint())
			hi := lo >> 63
			if hasHi {
				hi += unzigzag(r.uvarint())
			}
			if r.bad {
				return nil, false
			}
			s := vec.Int128{Lo: uint64(lo), Hi: hi}
			blockSums[blk] = s
			runSum.Add(s)
		}

		wantTotal := vec.Int128{Lo: uint64(totalLo), Hi: totalHi}
		if runSum != wantTotal {
			return nil, false
		}

		out[uint32(pid)] = &PartIntSums{
			TotalSum:    wantTotal,
			TotalCount:  totalCount,
			BlockSums:   blockSums,
			BlockCounts: blockCounts,
		}
	}

	if len(r.buf) != 0 {
		return nil, false
	}

	return out, true
}
