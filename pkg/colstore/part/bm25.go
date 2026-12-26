package part

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// BM25Stats counts non-null documents and all token occurrences, before
// deduplication and index budgeting. Norms are rounded only for scoring.
type BM25Stats struct {
	Docs, Tokens     uint64
	MinNorm, MaxNorm byte
}

// LXPT v1 already assigns WordIndex bits 29 and 28 to sectioned lists and
// extended summaries. SEC_BM25_STATS locates independent block suffixes so
// neither the boolean directory nor any posting range includes score bytes.
// Each suffix has [meta][tf][norms][miniMax], with separate CRC32Cs. Meta
// uses directory order, 4 bytes per term (maxTF, minNorm, tfBytes), plus
// a 16-bit posting count minus one for dictionaries (df counts rows).
type bm25Loc struct {
	BM25Stats
	block, path uint32
	kind        vec.Kind
	slot        uint32
	off, size   uint32
	length, crc [4]uint32
}

const (
	bmMeta = iota
	bmTF
	bmNorms
	bmMini
)

func tfBits(maxTF byte) uint {
	switch {
	case maxTF <= 1:
		return 0
	case maxTF <= 2:
		return 1
	case maxTF <= 4:
		return 2
	case maxTF <= 16:
		return 4
	default:
		return 0
	}
}

// Counts are excess occurrences (tf-1); a singleton list costs no bytes.
func appendTF(dst []byte, counts []uint32, maxTF byte) []byte {
	if maxTF == 1 {
		return dst
	}
	width := tfBits(maxTF)
	if width == 0 {
		for _, v := range counts {
			dst = binary.AppendUvarint(dst, uint64(v))
		}
		return dst
	}
	var packed byte
	var shift uint
	for _, v := range counts {
		packed |= byte(v) << shift
		shift += width
		if shift == 8 {
			dst = append(dst, packed)
			shift, packed = 0, 0
		}
	}
	if shift > 0 {
		dst = append(dst, packed)
	}
	return dst
}

// Grouping compresses presence, but frequencies still need flat posting
// order. Keep flat lists if more than a tenth of the listed terms repeat.
func (ix *indexBuffers) groupFrequenciesFit(order []int32) bool {
	repeated := 0
	for _, id := range order {
		if ix.tokens[id].repeated {
			repeated++
			if repeated > len(order)/10 {
				return false
			}
		}
	}
	return true
}

func (w *Writer) buildBM25(c *indexColumn, order []int32, universe int) {
	ix := &w.ix
	// searchLists copied the winning directory and lists into tail.
	// Borrow its trial buffers for the four streams instead of retaining a
	// second posting-sized workspace per parallel column encoder.
	norms, tfBytes, miniBytes, meta := grow(ix.lists, universe), ix.encoded[:0], ix.section[:0], ix.index[:0]
	e := &w.ents[c.ent]
	loc := bm25Loc{path: e.pathID, kind: e.kind, off: uint32(len(ix.bmOut))}
	loc.Docs, loc.MinNorm = uint64(c.col.Count), 255
	if c.col.Sparse && !c.dict {
		clear(norms)
	}
	// Value IDs occur in runs, including multiple strings of a variant.
	ids := ix.pairIDs[c.from:c.to]
	for id := range c.values {
		n := 0
		for n < len(ids) && ids[n] == uint32(id) {
			n++
		}
		ids = ids[n:]
		row, weight := id, uint32(1)
		if c.dict {
			weight = c.entryRows[id]
		} else if c.col.Sparse {
			row = c.col.Row(id)
		}
		norm := EncodeNorm(uint32(n))
		norms[row] = norm
		loc.MinNorm, loc.MaxNorm = min(loc.MinNorm, norm), max(loc.MaxNorm, norm)
		loc.Tokens += uint64(n) * uint64(weight)
	}

	// Page masks have consumed the original pairs. Reuse their token
	// buffer as a posting-aligned histogram only when a word repeated.
	var extra []uint32
	if len(ix.spans) > 0 {
		extra = ix.pairTokens[c.from : c.from+len(ix.postings)]
		clear(extra)
		for _, p := range ix.spans {
			extra[p]++
		}
	}
	for _, i := range order {
		t := &ix.tokens[i]
		var tf []uint32
		if t.repeated {
			tf = extra[t.at : t.at+t.n]
		}
		var mini []byte
		if t.rows >= 256 {
			start := len(miniBytes)
			miniBytes = append(miniBytes, make([]byte, 2*((universe+127)/128))...)
			mini = miniBytes[start:]
		}
		var maxTF byte
		minNorm := byte(255)
		for j, row := range w.listIDs(c, t) {
			freq := byte(1)
			if tf != nil {
				freq = byte(min(tf[j]+1, 255))
			}
			norm := norms[row]
			maxTF, minNorm = max(maxTF, freq), min(minNorm, norm)
			if mini != nil {
				k := row / 128 * 2
				if mini[k] == 0 || norm < mini[k+1] {
					mini[k+1] = norm
				}
				mini[k] = max(mini[k], freq)
			}
		}
		start := len(tfBytes)
		tfBytes = appendTF(tfBytes, tf, maxTF)
		if len(tfBytes)-start > math.MaxUint16 {
			// A single oversized varint stream cannot fit the directory.
			// Leave this column to the exact scan fallback.
			return
		}
		meta = append(meta, maxTF, minNorm)
		meta = binary.LittleEndian.AppendUint16(meta, uint16(len(tfBytes)-start))
		if c.dict {
			meta = binary.LittleEndian.AppendUint16(meta, uint16(t.n-1))
		}
	}
	ix.lists, ix.encoded, ix.section, ix.index = norms, tfBytes, miniBytes, meta
	if loc.MinNorm == loc.MaxNorm {
		norms = norms[:0]
	}
	for i, raw := range [4][]byte{meta, tfBytes, norms, miniBytes} {
		if len(raw) == 0 {
			continue
		}
		start := len(ix.bmOut)
		ix.bmOut = w.blobs.appendBlob(ix.bmOut, raw, &w.e.zbuf)
		loc.length[i] = uint32(len(ix.bmOut) - start)
		loc.crc[i] = crc32.Checksum(ix.bmOut[start:], castagnoli)
	}
	loc.size = uint32(len(ix.bmOut)) - loc.off
	c.bm = loc
}

func (w *Writer) appendBM25(loc bm25Loc, src []byte) {
	if loc.size == 0 {
		return
	}
	payload := src[loc.off : loc.off+loc.size]
	loc.block = uint32(len(w.index) / indexEntrySize)
	loc.off = uint32(len(w.block))
	w.block = append(w.block, payload...)
	w.bm25 = append(w.bm25, loc)
}

func (w *Writer) bm25Footer() []byte {
	dst := binary.AppendUvarint(make([]byte, 0, 1+36*len(w.bm25)), uint64(len(w.bm25)))
	for _, m := range w.bm25 {
		dst = binary.AppendUvarint(dst, uint64(m.block))
		dst = binary.AppendUvarint(dst, uint64(m.path))
		dst = append(dst, byte(m.kind))
		dst = binary.AppendUvarint(dst, m.Docs)
		dst = binary.AppendUvarint(dst, m.Tokens)
		dst = append(dst, m.MinNorm, m.MaxNorm)
		dst = binary.AppendUvarint(dst, uint64(m.off))
		for i, n := range m.length {
			dst = binary.AppendUvarint(dst, uint64(n))
			if n != 0 {
				dst = binary.LittleEndian.AppendUint32(dst, m.crc[i])
			}
		}
	}
	return dst
}

func (p *Part) readBM25(payload []byte) bool {
	r := reader{buf: payload}
	count := r.uvarint()
	if count == 0 || count > uint64(len(payload)/16) {
		return false
	}
	p.bm25 = make([]bm25Loc, count)
	p.soundBM25 = make([]atomic.Uint32, count)
	p.bm25Totals = make(map[uint32]BM25Stats)
	for i := range p.bm25 {
		m := &p.bm25[i]
		block, path := r.uvarint(), r.uvarint()
		kind := r.bytes(1)
		if r.bad || block >= uint64(p.NumBlocks()) || path >= uint64(len(p.paths)) {
			return false
		}
		m.slot = uint32(i)
		m.block, m.path, m.kind = uint32(block), uint32(path), vec.Kind(kind[0])
		m.Docs, m.Tokens = r.uvarint(), r.uvarint()
		norms := r.bytes(2)
		off := r.uvarint()
		rows, _, _ := p.BlockStats(int(block))
		if r.bad || off > math.MaxUint32 || m.Docs == 0 || m.Docs > uint64(rows) || m.Tokens == 0 ||
			(m.kind != vec.KindString && m.kind != vec.KindVariant) || norms[0] > norms[1] {
			return false
		}
		m.MinNorm, m.MaxNorm = norms[0], norms[1]
		m.off = uint32(off)
		for j := range m.length {
			n := r.uvarint()
			if n == 0 {
				continue
			}
			crc := r.bytes(4)
			if r.bad || n > math.MaxUint32-off {
				return false
			}
			m.length[j] = uint32(n)
			m.crc[j] = binary.LittleEndian.Uint32(crc)
			off += n
		}
		m.size = uint32(off) - m.off
		if i > 0 {
			prev := &p.bm25[i-1]
			if prev.block == m.block && prev.off+prev.size != m.off {
				return false
			}
			if prev.block != m.block && int(prev.off+prev.size) != p.BlockBytes(int(prev.block)) {
				return false
			}
		}
		if i == len(p.bm25)-1 && off != uint64(p.BlockBytes(int(block))) {
			return false
		}
		if m.length[bmMeta] == 0 || (m.length[bmNorms] == 0) != (m.MinNorm == m.MaxNorm) ||
			off > uint64(p.BlockBytes(int(block))) || (i > 0 && p.bm25[i-1].block > m.block) {
			return false
		}
		s := p.bm25Totals[m.path]
		if s.Docs == 0 {
			s.MinNorm = m.MinNorm
		}
		s.MinNorm, s.MaxNorm = min(s.MinNorm, m.MinNorm), max(s.MaxNorm, m.MaxNorm)
		s.Docs += m.Docs
		s.Tokens += m.Tokens
		if s.Tokens < m.Tokens {
			return false
		}
		p.bm25Totals[m.path] = s
	}
	return !r.bad && len(r.buf) == 0
}

// BM25Stats aggregates only indexed blocks. Missing blocks must contribute
// their length statistics separately via a text scan.
func (p *Part) BM25Stats(pathID uint32) (BM25Stats, bool) {
	s, ok := p.bm25Totals[pathID]
	return s, ok
}

func (p *Part) bm25Block(i int) []bm25Loc {
	start, _ := slices.BinarySearchFunc(p.bm25, i, func(m bm25Loc, i int) int { return int(m.block) - i })
	end := start
	for end < len(p.bm25) && int(p.bm25[end].block) == i {
		end++
	}
	return p.bm25[start:end]
}

// copyBM25 carries over only the word indexes that survived recoding.
// Column offsets and path IDs can both change on a block-copy merge.
func (w *Writer) copyBM25(scores []bm25Loc, data []byte) error {
	for _, m := range scores {
		for _, e := range w.blockWordEntries {
			if e.pathID != m.path || e.kind != m.kind {
				continue
			}
			at := m.off
			for i, n := range m.length {
				if n > 0 && crc32.Checksum(data[at:at+n], castagnoli) != m.crc[i] {
					return ErrCorrupt
				}
				at += n
			}
			w.appendBM25(m, data)
			break
		}
	}
	return nil
}

// BM25Index is valid until the owning WordIndex or Block is reused.
// Its postings, like WordIndex.AppendList, address rows for flat columns
// and dictionary entries for dictionary columns.
type BM25Index struct {
	bm25Loc
	x        *WordIndex
	sound    *atomic.Uint32
	raw, buf [4][]byte
	stride   int
}

func (m *BM25Index) held() int {
	if m == nil {
		return 0
	}
	return cap(m.buf[0]) + cap(m.buf[1]) + cap(m.buf[2]) + cap(m.buf[3])
}

// BM25 loads the impact directory of an already open word index. A nil
// result with no error means the column requires text scoring.
func (b *Block) BM25(ref *ColumnRef, x *WordIndex) (*BM25Index, error) {
	if ref == nil || ref.bad || x == nil || x.b != b || x.slot != ref.slot {
		return nil, ErrCorrupt
	}
	cols := b.part.bm25Block(b.index)
	for i := range cols {
		loc := &cols[i]
		if loc.path != ref.PathID || loc.kind != ref.Kind {
			continue
		}
		if x.bm == nil {
			x.bm = new(BM25Index)
		}
		m := x.bm
		*m = BM25Index{bm25Loc: *loc, x: x, buf: m.buf, stride: 4, sound: &b.part.soundBM25[loc.slot]}
		if x.entries {
			m.stride = 6
		}
		if _, err := m.load(bmMeta, x.n*m.stride); err != nil {
			return nil, err
		}
		return m, nil
	}
	return nil, nil
}

func (m *BM25Index) load(k, want int) ([]byte, error) {
	if m.raw[k] != nil {
		return m.raw[k], nil
	}
	b := m.x.b
	off := m.off
	for _, size := range m.length[:k] {
		off += size
	}
	n := m.length[k]
	if n == 0 {
		return nil, ErrCorrupt
	}
	mask := uint32(1) << k
	check := func(src []byte) bool {
		if b.data != nil && m.sound.Load()&mask != 0 {
			return true
		}
		if crc32.Checksum(src, castagnoli) != m.crc[k] {
			return false
		}
		if b.data != nil {
			m.sound.Or(mask)
		}
		return true
	}
	var src []byte
	if b.data != nil {
		src = b.data[off : off+n]
		if !check(src) {
			return nil, ErrCorrupt
		}
	} else {
		var err error
		src, err = b.pinChecked(off, n, check)
		if err != nil {
			return nil, err
		}
	}
	tail, rawLen, ok := skipBlob(src)
	if !ok || len(tail) != 0 || (want >= 0 && int(rawLen) != want) {
		return nil, ErrCorrupt
	}
	if src[0]&3 != blobStored {
		if err := m.reserve(k, int(rawLen)); err != nil {
			return nil, err
		}
	}
	raw, _, _, err := readBlob(src, &m.buf[k])
	if err != nil {
		return nil, err
	}
	m.raw[k] = raw
	return raw, nil
}

func (m *BM25Index) reserve(k, n int) error {
	if budget := m.x.activeBudget(); budget != nil {
		return m.x.reserveScratchGrowth(budget, max(0, n-cap(m.buf[k])))
	}
	return nil
}

// Impact returns the maximum frequency (255 means unbounded) and minimum
// norm of documents containing word i.
func (m *BM25Index) Impact(i int) (maxTF, minNorm uint8) {
	meta := m.raw[bmMeta][i*m.stride:]
	return meta[0], meta[1]
}

// Norms returns one norm per WordIndex universe position.
func (m *BM25Index) Norms() ([]byte, error) {
	if m.MinNorm == m.MaxNorm && m.raw[bmNorms] == nil {
		if err := m.reserve(bmNorms, m.x.universe); err != nil {
			return nil, err
		}
		dst := grow(m.buf[bmNorms], m.x.universe)
		for i := range dst {
			dst[i] = m.MinNorm
		}
		m.buf[bmNorms], m.raw[bmNorms] = dst, dst
	}
	return m.load(bmNorms, m.x.universe)
}

// AppendTF appends the exact frequencies in AppendList order.
func (m *BM25Index) AppendTF(i int, dst []uint32) ([]uint32, error) {
	n := m.x.Rows(i)
	meta := m.raw[bmMeta]
	at := i * m.stride
	if m.x.entries {
		n = int(binary.LittleEndian.Uint16(meta[at+4:])) + 1
	}
	maxTF := meta[at]
	if maxTF == 0 || n > m.x.universe {
		return dst, ErrCorrupt
	}
	dst = slices.Grow(dst, n)
	if maxTF == 1 {
		for range n {
			dst = append(dst, 1)
		}
		return dst, nil
	}
	raw, err := m.load(bmTF, -1)
	if err != nil {
		return dst, err
	}
	off := 0
	for j := 2; j < at; j += m.stride {
		off += int(binary.LittleEndian.Uint16(meta[j:]))
	}
	end := off + int(binary.LittleEndian.Uint16(meta[at+2:]))
	if end > len(raw) {
		return dst, ErrCorrupt
	}
	raw = raw[off:end]
	width := tfBits(maxTF)
	if width > 0 {
		if len(raw) != (n*int(width)+7)/8 {
			return dst, ErrCorrupt
		}
		mask := byte(1<<width) - 1
		for j := range n {
			shift := uint(j) * width
			dst = append(dst, uint32(raw[shift>>3]>>(shift&7)&mask)+1)
		}
		return dst, nil
	}
	for range n {
		v, size := binary.Uvarint(raw)
		if size <= 0 || v >= math.MaxUint32 {
			return dst, ErrCorrupt
		}
		raw = raw[size:]
		dst = append(dst, uint32(v)+1)
	}
	if len(raw) != 0 {
		return dst, ErrCorrupt
	}
	return dst, nil
}

// MiniMax returns interleaved (maxTF,minNorm) bytes per 128 positions,
// or nil for a word held by fewer than 256 rows. A zero maxTF is empty.
func (m *BM25Index) MiniMax(i int) ([]byte, error) {
	if m.x.Rows(i) < 256 {
		return nil, nil
	}
	raw, err := m.load(bmMini, -1)
	if err != nil {
		return nil, err
	}
	stride := 2 * ((m.x.universe + 127) / 128)
	off := 0
	for j := range i {
		if m.x.Rows(j) >= 256 {
			off += stride
		}
	}
	if off+stride > len(raw) {
		return nil, ErrCorrupt
	}
	return raw[off : off+stride], nil
}
