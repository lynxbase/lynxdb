package part

import (
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"maps"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// LXIX v1 is an acceleration structure for one immutable LXPT object. Its
// compressed hot tail contains field directories, coverage bitmaps and
// prefix-compressed WordIndex dictionaries. Runs precede the hot tail when
// large. Small runs share the compressed tail (one GET for all query terms).
// An incomplete dictionary can prove presence but never absence.
const (
	impactMagic   = "LXIX"
	impactHeader  = 16
	impactTrailer = 32
	impactInline  = 512 << 10
	impactEntry   = 24 // DF, maxTF, minNorm, blocks, offset, length, CRC32C
)

// BlockImpact is a conservative bound on one folded word in a block.
// Unknown entries require a normal WordIndex lookup or text scan.
type BlockImpact struct {
	lists, scoring ByteRange
	DF             uint32
	MaxTF, MinNorm uint8
	Known          bool
}

type impactRun struct {
	data           []byte
	df             uint64
	last, count    int
	maxTF, minNorm uint8
}

func (r *impactRun) add(block, df int, tf, norm uint8, section int) {
	r.data = binary.AppendUvarint(r.data, uint64(block-r.last))
	r.data = binary.AppendUvarint(r.data, uint64(df))
	r.data = append(r.data, tf, norm, byte(section))
	r.df += uint64(df)
	if r.count == 0 || norm < r.minNorm {
		r.minNorm = norm
	}
	r.maxTF = max(r.maxTF, tf)
	r.last = block
	r.count++
}

func appendImpactRange(dst []byte, off, size uint64) []byte {
	dst = binary.AppendUvarint(dst, off)
	return binary.AppendUvarint(dst, size)
}

// collectImpacts reads directory bytes only. Section descriptors are shared
// by all terms in a posting section instead of repeated for every term.
func (p *Part) collectImpacts(ctx context.Context, id uint32, dict map[string]*impactRun) ([]byte, []byte, error) {
	var b Block
	b.SetContext(ctx)
	defer b.Release()
	complete := make([]byte, (p.NumBlocks()+7)/8)
	var spans, word []byte
	for i := range p.NumBlocks() {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := p.OpenBlock(i, &b); err != nil {
			return nil, nil, err
		}
		ref, ok := b.Column(id, vec.KindString)
		_, hasVariant := b.Column(id, vec.KindVariant)
		if !ok && !hasVariant && !p.hasRest {
			complete[i>>3] |= 1 << (i & 7)
		}
		// The scalar ranking path currently scores strings only. Leave
		// variant blocks unknown so their field totals cannot leak into IDF.
		if !ok || hasVariant {
			continue
		}
		x, err := b.Words(ref)
		if err != nil {
			return nil, nil, err
		}
		if x == nil {
			continue
		}
		m, err := b.BM25(ref, x)
		if err != nil {
			return nil, nil, err
		}
		if m == nil {
			continue
		}
		if x.Complete() {
			complete[i>>3] |= 1 << (i & 7)
		}
		spans = binary.AppendUvarint(spans, uint64(i))
		spans = appendImpactRange(spans, uint64(b.start)+uint64(m.off), uint64(m.size))
		spans = append(spans, byte(x.Sections()))
		if x.secCount == 0 {
			off := uint64(b.start)
			if x.groupLists {
				off = x.groupListsOff
			}
			spans = appendImpactRange(spans, off+uint64(x.listsOff), uint64(x.listsLen))
		} else {
			for k := range x.Sections() {
				off, end := x.listSectionAbsSpan(k)
				spans = appendImpactRange(spans, off, end-off)
			}
		}
		for j := range x.Words() {
			word = x.AppendWord(j, word[:0])
			if len(word) == 0 || len(word) > maxWordBytes {
				return nil, nil, ErrCorrupt
			}
			r := dict[string(word)]
			if r == nil {
				r = &impactRun{}
				dict[string(word)] = r
			}
			tf, norm := m.Impact(j)
			section := 0
			if x.secCount > 0 {
				section = x.wordSection(j)
			}
			r.add(i, x.Rows(j), tf, norm, section)
		}
	}
	return complete, spans, nil
}

// BuildImpacts returns an immutable .lxidx object and the hot-tail length
// to publish in the manifest. Parts without indexed text need no companion.
func (p *Part) BuildImpacts(ctx context.Context) ([]byte, int, error) {
	return p.buildImpacts(ctx, impactInline)
}

func (p *Part) buildImpacts(ctx context.Context, inlineLimit int) ([]byte, int, error) {
	var hot, runs []byte
	for id := range p.paths {
		stats, ok := p.BM25Stats(uint32(id))
		if !ok {
			continue
		}
		dict := make(map[string]*impactRun)
		complete, spans, err := p.collectImpacts(ctx, uint32(id), dict)
		if err != nil {
			return nil, 0, err
		}
		if len(dict) == 0 {
			continue
		}
		keys := slices.Sorted(maps.Keys(dict))
		var words, buckets, entries []byte
		for i, key := range keys {
			if i%wordBucket == 0 {
				buckets = binary.LittleEndian.AppendUint32(buckets, uint32(len(words)))
				words = append(words, byte(len(key)))
				words = append(words, key...)
			} else {
				n := commonPrefixLen([]byte(keys[i-1]), []byte(key))
				words = append(words, byte(n), byte(len(key)-n))
				words = append(words, key[n:]...)
			}
			r := dict[key]
			entries = binary.LittleEndian.AppendUint64(entries, r.df)
			entries = append(entries, r.maxTF, r.minNorm)
			entries = binary.LittleEndian.AppendUint16(entries, uint16(min(r.count, 65535)))
			entries = binary.LittleEndian.AppendUint32(entries, uint32(len(runs)))
			entries = binary.LittleEndian.AppendUint32(entries, uint32(len(r.data)))
			entries = binary.LittleEndian.AppendUint32(entries, crc32.Checksum(r.data, castagnoli))
			runs = append(runs, r.data...)
		}
		hot = binary.AppendUvarint(hot, uint64(id))
		hot = binary.AppendUvarint(hot, stats.Docs)
		hot = binary.AppendUvarint(hot, stats.Tokens)
		hot = binary.AppendUvarint(hot, uint64(len(keys)))
		hot = binary.AppendUvarint(hot, uint64(len(spans)))
		hot = binary.AppendUvarint(hot, uint64(len(words)))
		hot = append(hot, complete...)
		hot = append(hot, spans...)
		hot = append(hot, words...)
		hot = append(hot, buckets...)
		hot = append(hot, entries...)
		if len(hot) > maxSectionSize || len(runs) > maxSectionSize {
			return nil, 0, nil
		}
	}
	if len(hot) == 0 {
		return nil, 0, nil
	}
	// Preserve the dictionary length so inlined runs need no extra framing.
	dirLen := len(hot)
	if dirLen+len(runs) <= inlineLimit {
		hot = append(hot, runs...)
		runs = nil
	}
	out := append(runs, impactMagic...)
	out = binary.LittleEndian.AppendUint32(out, 1)
	out = binary.LittleEndian.AppendUint32(out, uint32(p.NumBlocks()))
	out = binary.LittleEndian.AppendUint32(out, uint32(dirLen))
	var codec blobCodec
	var scratch []byte
	out = codec.appendBlob(out, hot, &scratch)
	out = binary.LittleEndian.AppendUint64(out, uint64(len(runs)))
	out = binary.LittleEndian.AppendUint64(out, uint64(len(out)-len(runs)-8))
	out = binary.LittleEndian.AppendUint64(out, p.totalSize)
	out = binary.LittleEndian.AppendUint32(out, crc32.Checksum(out[len(runs):], castagnoli))
	out = append(out, impactMagic...)
	return out, len(out) - len(runs), nil
}

type impactField struct {
	id                       uint32
	complete, spans, entries []byte
	words, buckets           []byte
}

// Impacts owns the pinned directory of one immutable sidecar. Concurrent
// lookups use private WordIndex cursors. Close after the last lookup.
type Impacts struct {
	part   *Part
	src    PartSource
	view   SectionView
	fields []impactField
	inline []byte
	runs   int64
	acct   mem.Account
}

// OpenImpacts opens the remote ranking directory lazily. Local and older
// parts return (nil,nil), leaving the ordinary index as the source of truth.
func (p *Part) OpenImpacts(ctx context.Context) (*Impacts, error) {
	opener, ok := p.source.(interface {
		OpenImpactSource() (PartSource, int64, error)
	})
	if !ok {
		return nil, nil
	}
	src, tail, err := opener.OpenImpactSource()
	if err != nil || src == nil {
		return nil, err
	}
	x := &Impacts{part: p, src: src, acct: mem.NewAccount(mem.BudgetFrom(ctx), "BM25 impact directory")}
	if err = x.open(ctx, tail); err != nil {
		x.Close()
		return nil, err
	}
	return x, nil
}

func (x *Impacts) open(ctx context.Context, tail int64) error {
	if tail < impactHeader+impactTrailer || tail > x.src.Size() {
		return ErrCorrupt
	}
	x.runs = x.src.Size() - tail
	v, err := x.src.PinRange(ctx, x.runs, tail)
	if err != nil {
		return err
	}
	x.view = v
	d := v.Data
	if int64(len(d)) != tail || string(d[:4]) != impactMagic || binary.LittleEndian.Uint32(d[4:]) != 1 ||
		int(binary.LittleEndian.Uint32(d[8:])) != x.part.NumBlocks() {
		return ErrCorrupt
	}
	t := d[len(d)-impactTrailer:]
	if binary.LittleEndian.Uint64(t) != uint64(x.runs) || binary.LittleEndian.Uint64(t[8:]) != uint64(len(d)-impactTrailer) ||
		binary.LittleEndian.Uint64(t[16:]) != x.part.totalSize || binary.LittleEndian.Uint32(t[24:]) != crc32.Checksum(d[:len(d)-8], castagnoli) ||
		string(t[28:]) != impactMagic {
		return ErrCorrupt
	}
	raw := d[impactHeader : len(d)-impactTrailer]
	r := reader{buf: raw}
	if head := r.uvarint(); head&3 != blobStored {
		n := r.uvarint()
		if r.bad || n > maxSectionSize {
			return ErrCorrupt
		}
		if err := x.acct.ReserveNow(int64(n)); err != nil {
			return err
		}
	}
	var buf []byte
	data, rest, _, err := readBlob(raw, &buf)
	n := int(binary.LittleEndian.Uint32(d[12:]))
	if err != nil || len(rest) != 0 || n <= 0 || n > len(data) || (x.runs > 0 && n != len(data)) {
		return ErrCorrupt
	}
	x.inline = data[n:]
	r = reader{buf: data[:n]}
	for len(r.buf) > 0 {
		id := r.uvarint()
		if id >= uint64(len(x.part.paths)) {
			return ErrCorrupt
		}
		stats, ok := x.part.BM25Stats(uint32(id))
		if !ok || stats.Docs != r.uvarint() || stats.Tokens != r.uvarint() {
			return ErrCorrupt
		}
		count, spans, words := r.uvarint(), r.uvarint(), r.uvarint()
		if count == 0 || count > uint64(len(r.buf)/impactEntry) {
			return ErrCorrupt
		}
		f := impactField{id: uint32(id)}
		f.complete = r.bytes(uint64((x.part.NumBlocks() + 7) / 8))
		f.spans = r.bytes(spans)
		f.words = r.bytes(words)
		f.buckets = r.bytes(4 * ((count + wordBucket - 1) / wordBucket))
		f.entries = r.bytes(count * impactEntry)
		if r.bad {
			return ErrCorrupt
		}
		for off := 0; off < len(f.buckets); off += 4 {
			if int(binary.LittleEndian.Uint32(f.buckets[off:])) >= len(f.words) {
				return ErrCorrupt
			}
		}
		x.fields = append(x.fields, f)
	}
	return nil
}

// Close releases both the cache pin and any decompression reservation.
func (x *Impacts) Close() {
	x.view.Release()
	x.acct.ReleaseAll()
	_ = x.src.Close()
}

type impactProbe struct {
	term     int
	entry    []byte
	off, end int64
}

// readRuns pins one bounded span covering adjacent runs, but verifies each
// run against its own checksum. Inline runs use the already pinned directory.
func (x *Impacts) readRuns(ctx context.Context, dst [][]BlockImpact, spans []byte, probes []impactProbe, end int64) error {
	off := probes[0].off
	var data []byte
	if x.runs > 0 {
		v, err := x.src.PinRange(ctx, off, end-off)
		if err != nil {
			return err
		}
		defer v.Release()
		if int64(len(v.Data)) != end-off {
			return ErrCorrupt
		}
		data = v.Data
	} else {
		data = x.inline[off:end]
	}
	for _, p := range probes {
		run := data[p.off-off : p.end-off]
		if crc32.Checksum(run, castagnoli) != binary.LittleEndian.Uint32(p.entry[20:]) {
			return ErrCorrupt
		}
		if err := x.decodeRun(dst[p.term], run, spans, p.entry); err != nil {
			return err
		}
	}
	return nil
}

func readImpactRange(r *reader, size uint64) ByteRange {
	off, n := r.uvarint(), r.uvarint()
	if off > size || n > size-off {
		r.bad = true
	}
	return ByteRange{Off: int64(off), Len: int64(n)}
}

// LookupMany returns a dense run per folded term, in query order. Absent
// entries in complete columns are known zeroes. Unlisted words in partial
// indexes stay unknown. The caller accounts for the returned run storage.
func (x *Impacts) LookupMany(ctx context.Context, field string, words []string) ([][]BlockImpact, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	blocks := x.part.NumBlocks()
	dst := make([][]BlockImpact, len(words))
	flat := make([]BlockImpact, blocks*len(words))
	for i := range dst {
		dst[i] = flat[:blocks:blocks]
		flat = flat[blocks:]
	}
	if err := x.lookup(ctx, field, words, dst); err != nil {
		return nil, err
	}
	return dst, nil
}

func (x *Impacts) lookup(ctx context.Context, field string, words []string, dst [][]BlockImpact) error {
	id, ok := x.part.PathID(field)
	if !ok {
		if !x.part.hasRest {
			for _, run := range dst {
				for i := range run {
					run[i].Known = true
				}
			}
		}
		return nil
	}
	for _, f := range x.fields {
		if f.id != id {
			continue
		}
		dict := WordIndex{words: f.words, buckets: f.buckets, n: len(f.entries) / impactEntry}
		var local [8]impactProbe
		probes := local[:0]
		for term, word := range words {
			for i := range dst[term] {
				dst[term][i].Known = f.complete[i>>3]&(1<<(i&7)) != 0
			}
			i, found := dict.Find([]byte(word))
			if !found {
				continue
			}
			entry := f.entries[i*impactEntry:]
			off := int64(binary.LittleEndian.Uint32(entry[12:]))
			end := off + int64(binary.LittleEndian.Uint32(entry[16:]))
			if off == end || end > max(x.runs, int64(len(x.inline))) {
				return ErrCorrupt
			}
			probes = append(probes, impactProbe{term, entry, off, end})
		}
		slices.SortFunc(probes, func(a, b impactProbe) int { return cmp.Compare(a.off, b.off) })
		for len(probes) > 0 {
			end := probes[0].end
			n := 1
			for n < len(probes) && probes[n].off-end <= 128<<10 && probes[n].end-probes[0].off <= 2<<20 {
				end = max(end, probes[n].end)
				n++
			}
			if err := x.readRuns(ctx, dst, f.spans, probes[:n], end); err != nil {
				return err
			}
			probes = probes[n:]
		}
		break
	}
	return nil
}

func (x *Impacts) decodeRun(dst []BlockImpact, data, spans, entry []byte) error {
	run, refs := reader{buf: data}, reader{buf: spans}
	block := 0
	var total uint64
	count := 0
	var maxTF byte
	minNorm := byte(255)
	for len(run.buf) > 0 {
		delta, df := run.uvarint(), run.uvarint()
		m := run.bytes(3)
		if run.bad || delta >= uint64(len(dst)-block) || df == 0 || df > 65536 || m[0] == 0 || delta == 0 && total > 0 {
			return ErrCorrupt
		}
		block += int(delta)
		total += df
		count++
		maxTF, minNorm = max(maxTF, m[0]), min(minNorm, m[1])
		hit := BlockImpact{DF: uint32(df), MaxTF: m[0], MinNorm: m[1], Known: true}
		for {
			idx := refs.uvarint()
			hit.scoring = readImpactRange(&refs, x.part.totalSize)
			n := refs.bytes(1)
			if refs.bad || idx > uint64(block) || n[0] == 0 || n[0] > maxListSections {
				return ErrCorrupt
			}
			for k := range n[0] {
				span := readImpactRange(&refs, x.part.totalSize)
				if k == m[2] {
					hit.lists = span
				}
			}
			if refs.bad {
				return ErrCorrupt
			}
			if idx == uint64(block) {
				if m[2] >= n[0] {
					return ErrCorrupt
				}
				break
			}
		}
		dst[block] = hit
	}
	if total != binary.LittleEndian.Uint64(entry) || maxTF != entry[8] || minNorm != entry[9] || uint16(min(count, 65535)) != binary.LittleEndian.Uint16(entry[10:]) {
		return ErrCorrupt
	}
	return nil
}

// PrefetchImpacts requests the surviving block's posting and scoring
// ranges only. The directory may be closed before scheduling the reads.
func (p *Part) PrefetchImpacts(ctx context.Context, runs [][]BlockImpact, block int) {
	if p.source == nil || ctx.Err() != nil {
		return
	}
	ranges := make([]ByteRange, 0, 2*len(runs))
	for _, run := range runs {
		if block < 0 || block >= len(run) {
			continue
		}
		hit := run[block]
		if hit.Known && hit.DF > 0 {
			if hit.lists.Len > 0 {
				ranges = append(ranges, hit.lists)
			}
			ranges = append(ranges, hit.scoring)
		}
	}
	slices.SortFunc(ranges, func(a, b ByteRange) int { return cmp.Compare(a.Off, b.Off) })
	out := ranges[:0]
	for _, r := range ranges {
		if len(out) > 0 {
			last := &out[len(out)-1]
			if r.Off-last.Off-last.Len <= 128<<10 && r.Off+r.Len-last.Off <= 2<<20 {
				last.Len = max(last.Len, r.Off+r.Len-last.Off)
				continue
			}
		}
		out = append(out, r)
	}
	if len(out) > 0 {
		p.source.PrefetchRanges(ctx, out)
	}
}
