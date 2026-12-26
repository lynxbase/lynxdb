package part

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math/rand/v2"
	"slices"

	"github.com/cespare/xxhash/v2"
	"github.com/klauspost/compress/dict"
	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	zdictMinRawBytes = 4 << 20
	zdictMinRows     = 256
	zdictMinGainPct  = 15
	zdictHoldout     = 64
	zdictSampleLen   = 16 << 10
	// The builder indexes each distinct six-byte sequence in multiple maps.
	// Limit its input independently of the 16 MiB frame sample pool.
	zdictTrainFrames  = 16
	zdictSamplePool   = 16 << 20
	zdictBuilderBytes = 96 << 20
	zdictEncoderBytes = 16 << 20
)

type zdictKey struct {
	path string
	kind vec.Kind
}
type zdictPlan struct {
	key     zdictKey
	slot    uint16
	id, crc uint32
	data    []byte
	encoder *zstd.Encoder
}
type zdictPlans struct {
	plans []*zdictPlan
	used  []*zdictPlan
	tried map[string]uint64
	mem   mergeReservation
	size  int
}

func (z *zdictPlans) find(path string, kind vec.Kind) *zdictPlan {
	if z != nil {
		for _, p := range z.plans {
			if p.key.path == path && p.key.kind == kind {
				return p
			}
		}
	}
	return nil
}

// Assign slots in output order after parallel encoders join. A range may
// shrink after planning or encode only constants for a candidate path.
func (z *zdictPlans) use(p *zdictPlan) uint16 {
	if p.slot == 0 {
		z.used = append(z.used, p)
		p.slot = uint16(len(z.used))
	}
	return p.slot
}

// Copying is safe only when every referenced dictionary survives the merge.
// A plain source must also be rewritten when it could bypass a new plan.
func (w *Writer) copyZstdCompatible(src *Part) bool {
	if src.incompatFlags&IncompatZstdDicts == 0 {
		return w.opts.Level != LevelCompact && (w.zdicts == nil || len(w.zdicts.plans) == 0)
	}
	if w.zdicts == nil || len(src.zdicts.entries) != len(w.zdicts.plans) {
		return false
	}
	for _, e := range src.zdicts.entries {
		p := w.zdicts.find(src.paths[e.PathID], e.Kind)
		if p == nil || p.id != e.ID || p.crc != e.CRC32C {
			return false
		}
	}
	return true
}

func (p *zdictPlan) compress(raw []byte, buf *[]byte) []byte {
	*buf = p.encoder.EncodeAll(raw, (*buf)[:0])
	if len(*buf) >= len(raw) {
		return raw
	}
	return *buf
}

// blobTableFor reads only the HOT chunk. FrameRawLen includes the short
// length table, so its sum conservatively bounds decoded column memory.
func (b *Block) blobTableFor(ref *ColumnRef) (BlobChunkHeader, *BlobFrameTable, error) {
	chunk, err := b.chunk(ref)
	if err != nil {
		return BlobChunkHeader{}, nil, err
	}
	chunk, ok := skipInlinePresence(ref, chunk)
	if !ok {
		return BlobChunkHeader{}, nil, ErrCorrupt
	}
	h, rest, err := parseBlobChunkHeader(chunk)
	if err != nil {
		return h, nil, err
	}
	t := &b.d.blobTable
	return h, t, parseBlobFrameTable(rest, h.FrameCount, h.BlobLen, ref.Count, &b.d.zbuf, t)
}

func (t *BlobFrameTable) rawBytes() uint64 {
	var n uint64
	for _, v := range t.FrameRawLen {
		n += uint64(v)
	}
	return n
}

type zdictCandidate struct {
	key                       zdictKey
	raw, rows, tried          uint64
	reuse                     *Part
	slot                      uint16
	existing, largest, stored uint64
	maxFlat                   uint64
}

// Do not train on values outside a bounded merge, even when they share
// an input block with rows that will be written.
func (m *merger) zdictBlock(p *Part, i int) bool {
	_, minTime, _ := p.BlockStats(i)
	return RowAtLeast(p.firstKeys[i], minTime, m.lo) && !blockMayReach(p, i, m.hi)
}

func (m *merger) planZstdDicts() error {
	w := m.w
	// MergeBoundsLimit writes tier 1 and above. Enabling blob output here
	// leaves the ordinary WriteBatch flush path and its format alone.
	var candidates []zdictCandidate
	var lookup map[zdictKey]int
	var b Block
	defer b.Release()
	for _, c := range m.cursors {
		if c.done {
			continue
		}
		p := c.part
		for i := c.firstBlock; i < c.endBlock; i++ {
			if !m.zdictBlock(p, i) {
				continue
			}
			if err := p.OpenBlock(i, &b); err != nil {
				return err
			}
			for j := range b.Columns() {
				ref := &b.cols[j]
				if ref.bad || ref.enc != encFlat || ref.Kind != vec.KindString && ref.Kind != vec.KindVariant || ref.Count == 0 {
					continue
				}
				path := p.paths[ref.PathID]
				if ref.Kind == vec.KindString && w.sharedPlan(path) != nil {
					continue
				}
				var raw uint64
				var hdr BlobChunkHeader
				if ref.Blob() {
					h, t, err := b.blobTableFor(ref)
					if err != nil {
						return err
					}
					hdr, raw = h, t.rawBytes()
				} else {
					raw = uint64(b.dataSize(ref))
					if !w.blobCandidate(path, raw, ref.Count) {
						continue
					}
				}
				key := zdictKey{path, ref.Kind}
				idx, ok := lookup[key]
				if !ok {
					if lookup == nil {
						lookup = make(map[zdictKey]int)
					}
					idx = len(candidates)
					lookup[key] = idx
					candidates = append(candidates, zdictCandidate{key: key})
				}
				cand := &candidates[idx]
				cand.rows += uint64(ref.Count)
				cand.raw += raw
				if !ref.Blob() {
					cand.maxFlat = max(cand.maxFlat, raw)
				}
				if p.zdicts != nil {
					cand.tried = max(cand.tried, p.zdicts.tried[ref.PathID])
				}
				if hdr.Codec == blobCodecZstdDict {
					e, err := p.blobDict(ref, hdr)
					if err != nil {
						return err
					}
					if cand.reuse == nil || p.totalSize > cand.largest {
						if cand.reuse != nil {
							prior := cand.reuse.zdicts.entries[cand.slot-1]
							if e.ID != prior.ID || e.CRC32C != prior.CRC32C {
								cand.existing, cand.stored = 0, 0
							}
						}
						cand.reuse, cand.largest, cand.slot = p, p.totalSize, hdr.ZdictID
					}
					chosen := cand.reuse.zdicts.entries[cand.slot-1]
					if e.ID == chosen.ID && e.CRC32C == chosen.CRC32C {
						cand.existing += raw
						cand.stored += hdr.BlobLen
					}
				}
			}
		}
	}
	for i := range candidates {
		c := &candidates[i]
		if c.rows < zdictMinRows || c.raw < zdictMinRawBytes {
			continue
		}
		if w.zdicts == nil {
			z := &zdictPlans{mem: mergeReservation{budget: w.opts.DictionaryBudget}}
			if z.mem.budget == nil {
				z.mem.budget = &defaultDictionaryLimit
			}
			w.zdicts = z
		}
		z := w.zdicts
		if c.reuse == nil && c.tried > c.raw/2 {
			z.reject(c.key.path, c.tried)
			continue
		}
		if err := c.plan(m, z); err != nil {
			return err
		}
	}
	// Reuse may now allow compact-level block copies that were not possible
	// when the merge initialized its cursors.
	if w.zdicts != nil && len(w.zdicts.plans) > 0 {
		for _, cur := range m.cursors {
			if !cur.done && m.canCopy(cur.part) {
				m.mayCopy = true
				break
			}
		}
	}
	return nil
}

func (z *zdictPlans) reject(path string, n uint64) {
	if z.tried == nil {
		z.tried = make(map[string]uint64)
	}
	z.tried[path] = max(n, z.tried[path])
}

func (c *zdictCandidate) plan(m *merger, z *zdictPlans) error {
	target := m.w.opts.ZstdDictSize
	if target == 0 {
		target = zdictTargetSize
	}
	if target < zdictMinSize || target > zdictMaxSize || z.size+target+4 > zdictMaxRegion || !z.mem.take(zdictEncoderBytes) {
		return nil
	}
	keep := false
	defer func() {
		if !keep {
			z.mem.release(zdictEncoderBytes)
		}
	}()
	var old []byte
	if c.reuse != nil {
		d, err := c.reuse.zstdDec(m.last.context())
		if err != nil {
			return err
		}
		// The source mapping may close before the writer emits its footer.
		s := c.reuse.zdicts
		if data := s.dictionary(d.region, s.entries[c.slot-1]); len(data) <= target {
			old = bytes.Clone(data)
		}
	}
	var plan *zdictPlan
	if len(old) > 0 && c.existing*4 >= 3*c.raw {
		plan = newZdictPlan(old)
	} else {
		scratch := int64(zdictSamplePool + 2*c.maxFlat)
		if !z.mem.take(scratch) {
			return nil
		}
		defer z.mem.release(scratch)
		pool := getBuf(zdictSamplePool)
		defer putBuf(pool)
		sample := zdictSample{pool: pool.b[:0:zdictSamplePool]}
		if err := sample.collect(m, c); err != nil {
			return err
		}
		if sample.n < zdictHoldout {
			return nil
		}
		if len(old) > 0 {
			p := newZdictPlan(old)
			if p != nil && sample.accepts(p, c, true) {
				plan = p
			}
		}
		if plan == nil {
			if sample.n <= zdictHoldout {
				return nil
			}
			sample.selectTraining()
			builderBytes := int64(zdictBuilderBytes)
			if len(sample.common) >= DefaultBlobMinAvgBytes {
				builderBytes = 4 << 20
			}
			if !z.mem.take(builderBytes) {
				return nil
			}
			data := sample.trainZstdDict(target)
			z.mem.release(builderBytes)
			sample.train = nil
			plan = newZdictPlan(data)
			if plan == nil || !sample.accepts(plan, c, false) {
				z.reject(c.key.path, c.raw)
				return nil
			}
		}
	}
	if plan == nil {
		return nil
	}
	for _, other := range z.plans {
		if other.id == plan.id {
			return nil
		}
	}
	plan.key = c.key

	z.plans = append(z.plans, plan)
	z.size += len(plan.data) + 4
	keep = true
	return nil
}

func newZdictPlan(data []byte) *zdictPlan {
	if len(data) < zdictMinSize {
		return nil
	}
	// Resetting the better encoder's multi-MiB match tables for every small
	// frame dominates compaction. Test the exact faster codec we will write.
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDict(data),
		zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithAllLitEntropyCompression(true),
		zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(128<<10), zstd.WithEncoderCRC(false))
	if err != nil {
		return nil
	}
	return &zdictPlan{data: data, encoder: enc, id: binary.LittleEndian.Uint32(data[4:]), crc: crc32.Checksum(data, castagnoli)}
}

// The returned history can be much shorter than the requested size when
// only a small common prefix repeats. Prepend sampled history so offsets
// relative to the end of the dictionary stay valid.
func (s *zdictSample) trainZstdDict(target int) []byte {
	samples := s.train
	if len(samples) == 0 {
		return nil
	}
	var data []byte
	var err error
	if len(s.common) >= DefaultBlobMinAvgBytes {
		// A byte-identical prefix already gives the optimal single match. Train
		// the entropy tables directly, avoiding the builder's per-byte maps.
		data, err = zstd.BuildDict(zstd.BuildDictOptions{History: s.common[:min(len(s.common), target-1024)], Contents: samples, Offsets: [3]int{1, 4, 8}, Level: zstd.SpeedFastest})
	} else {
		data, err = dict.BuildZstdDict(samples, dict.Options{MaxDictSize: target - 1024, HashBytes: 6, ZstdLevel: zstd.SpeedBetterCompression})
	}
	if err != nil || len(data) > target {
		return nil
	}
	if len(data) < zdictMinSize {
		info, err := zstd.InspectDictionary(data)
		if err != nil {
			return nil
		}
		start := len(data) - info.ContentSize()
		padded := make([]byte, zdictMinSize)
		copy(padded, data[:start])
		for i := 0; start < zdictMinSize-info.ContentSize(); i++ {
			start += copy(padded[start:zdictMinSize-info.ContentSize()], samples[i%len(samples)])
		}
		copy(padded[start:], info.Content())
		data = padded
	}
	// Exclude the ID itself, as in the RFC-compatible range used by zstd.BuildDict.
	id := uint32(xxhash.Sum64(data[8:])%((1<<31)-32768)) + 32768
	binary.LittleEndian.PutUint32(data[4:], id|1)
	return data
}

const zdictPicks = zdictTrainFrames + zdictHoldout

type zdictSample struct {
	pool   []byte
	frames [zdictPicks][]byte
	n      int
	common []byte
	train  [][]byte
}

// Draw one frame per stratum across the range, without rereading a frame
// that spans two strata. Reservoir sampling gives every distinct frame an
// equal chance of being held out even when fewer than zdictPicks fit.
func (s *zdictSample) add(frame []byte, rng *rand.Rand) {
	at := len(s.pool)
	s.pool = append(s.pool, frame...)
	f := s.pool[at:len(s.pool):len(s.pool)]
	i := s.n
	if i >= zdictHoldout {
		if j := rng.IntN(i + 1); j < zdictHoldout {
			s.frames[j], f = f, s.frames[j]
		}
	}
	s.frames[i] = f
	s.n++
}

// Keep views into the reserved frame pool. The trainer indexes at most
// 16 KiB per distinct value, including for single-row oversized frames.
func (s *zdictSample) selectTraining() {
	s.train = make([][]byte, 0, zdictTrainFrames)
	var seen [zdictTrainFrames]uint64
	for i, frame := range s.frames[zdictHoldout:s.n] {
		r := reader{buf: frame}
		n := r.uvarint()
		if n == 0 || n > uint64(len(frame)) {
			continue
		}
		length := r.uvarint()
		for j := uint64(1); j < n; j++ {
			r.uvarint()
		}
		val := r.bytes(length)
		if r.bad || len(val) < 8 {
			continue
		}
		if len(s.train) == 0 {
			s.common = val[:min(len(val), 2*zdictSampleLen)]
		} else {
			s.common = s.common[:min(len(s.common), len(val))]
			for k, v := range s.common {
				if val[k] != v {
					s.common = s.common[:k]
					break
				}
			}
		}
		// Stagger the windows to cover schemas beyond an identical prompt.
		start := max(0, min(len(val)-zdictSampleLen, i*1024))
		val = val[start:min(start+zdictSampleLen, len(val))]
		h := xxhash.Sum64(val)
		if slices.Contains(seen[:len(s.train)], h) {
			continue
		}
		seen[len(s.train)] = h
		s.train = append(s.train, val)
	}
}

func (s *zdictSample) collect(m *merger, c *zdictCandidate) error {
	var b Block
	defer b.Release()
	var col vec.Column
	var buf []byte
	var base uint64
	rng := rand.New(rand.NewPCG(c.rows, c.raw))
	next := 0
	row := func() uint64 { return (2*uint64(next) + 1) * c.rows / (2 * zdictPicks) }
	for _, cur := range m.cursors {
		if cur.done {
			continue
		}
		p := cur.part
		id, ok := p.PathID(c.key.path)
		if !ok {
			continue
		}
		for i := cur.firstBlock; i < cur.endBlock && next < zdictPicks; i++ {
			if !m.zdictBlock(p, i) {
				continue
			}
			if err := p.OpenBlock(i, &b); err != nil {
				return err
			}
			ref, ok := b.Column(id, c.key.kind)
			if !ok || ref.enc != encFlat || ref.Count == 0 {
				continue
			}
			if !ref.Blob() && !m.w.blobCandidate(c.key.path, uint64(b.dataSize(ref)), ref.Count) {
				continue
			}
			end := base + uint64(ref.Count)
			if row() >= end {
				base = end
				continue
			}
			if ref.Blob() {
				h, t, err := b.blobTableFor(ref)
				if err != nil {
					return err
				}
				for next < zdictPicks && row() < end {
					f := t.FindFrame(uint32(row() - base))
					if f < 0 {
						return ErrCorrupt
					}
					if int(t.FrameRawLen[f]) > cap(s.pool)-len(s.pool) {
						return nil
					}
					if err := s.sampleBlob(&b, ref, h, t, f, rng); err != nil {
						return err
					}
					last := base + uint64(t.FrameFirstVal[f]) + uint64(t.FrameValues(f, ref.Count))
					for next < zdictPicks && row() < last {
						next++
					}
				}
			} else {
				if err := b.DecodeValues(ref, &col); err != nil {
					return err
				}
				flat := shred.Column{Count: ref.Count, Data: col.Data, Ends: col.Offsets[1:]}
				for from := 0; from < ref.Count && next < zdictPicks; {
					to := blobFrameEnd(&flat, from)
					if row() < base+uint64(to) {
						if flat.End(to-1)-uint64(col.Offsets[from]) > uint64(cap(s.pool)-len(s.pool)) {
							return nil
						}
						buf = encodeBlobFrame(buf, &flat, from, to)
						if len(buf) > cap(s.pool)-len(s.pool) {
							return nil
						}
						s.add(buf, rng)
						for next < zdictPicks && row() < base+uint64(to) {
							next++
						}
					}
					from = to
				}
			}
			base = end
		}
	}
	return nil
}

func (s *zdictSample) sampleBlob(b *Block, ref *ColumnRef, h BlobChunkHeader, t *BlobFrameTable, f int, rng *rand.Rand) error {
	p := b.part
	ext, off, err := p.validateBlobRange(h)
	if err != nil {
		return err
	}
	e, err := p.blobDict(ref, h)
	if err != nil {
		return err
	}
	sound := p.blobSoundFor(ref.slot, h.FrameCount)
	view, sec, err := b.pinColdFrame(ext, off, h.BlobOff+t.FrameOffs[f], t.FrameCompLen[f], t.FrameCRC[f], f, sound)
	if err != nil {
		return err
	}
	defer view.Release()
	raw, lease, err := p.decompressBlobFrame(b.context(), e, h.Codec, sec, t.FrameRawLen[f])
	if err != nil {
		return err
	}
	s.add(raw, rng)
	lease.release()
	return nil
}

func (s *zdictSample) accepts(plan *zdictPlan, c *zdictCandidate, reuse bool) bool {
	codecs()
	var buf []byte
	var raw, plain, compressed uint64
	for _, f := range s.frames[:zdictHoldout] {
		raw += uint64(len(f))
		buf = encoders[LevelCompact].EncodeAll(f, buf[:0])
		plain += uint64(min(len(buf), len(f)))
		compressed += uint64(len(plan.compress(f, &buf)))
	}
	if reuse && float64(raw)*float64(c.stored) < 0.95*float64(compressed)*float64(c.existing) {
		return false
	}
	return zdictGain(raw, plain, compressed, c.raw, len(plan.data))
}

func zdictGain(raw, plain, compressed, total uint64, size int) bool {
	return raw > 0 && total > 0 && float64(compressed)+float64(size+4)*float64(raw)/float64(total) <= float64(plain)*(100-zdictMinGainPct)/100
}
