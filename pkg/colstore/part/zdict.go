package part

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	zdictMinSize    = 32 << 10
	zdictMaxSize    = 112 << 10
	zdictTargetSize = 64 << 10
	// Keep the entire lazy load within one bounded range, even for wide schemas.
	zdictMaxRegion = 4 << 20
)

// ZstdDictEntry describes one RFC 8878 dictionary. BlobChunkHeader.ZdictID
// is its one-based slot in the footer. Frames carry the full ID.
type ZstdDictEntry struct {
	ID, PathID  uint32
	Kind        vec.Kind
	Off         uint64
	Len, CRC32C uint32
}

type zdictState struct {
	entries []ZstdDictEntry
	tried   map[uint32]uint64
	load    atomic.Pointer[zdictLoader]
	recheck atomic.Bool
}

type zdictLoader struct {
	get func() (*zdictDecoder, error)
}

type zdictDecoder struct {
	dec      *zstd.Decoder
	region   []byte
	view     SectionView
	reserved int64
}

func (w *Writer) writeZstdDicts() []byte {
	if w.zdicts == nil {
		return nil
	}
	plans := w.zdicts.used
	var tried []byte
	n := 0
	for id, path := range w.paths {
		if raw := w.zdicts.tried[path]; raw > 0 {
			tried = binary.AppendUvarint(tried, uint64(id))
			tried = binary.AppendUvarint(tried, raw)
			n++
		}
	}
	if len(plans) == 0 && n == 0 {
		return nil
	}
	buf := binary.AppendUvarint(nil, uint64(len(plans)))
	for _, plan := range plans {
		buf = binary.LittleEndian.AppendUint32(buf, plan.id)
		buf = binary.AppendUvarint(buf, uint64(w.ids[plan.key.path]))
		buf = append(buf, byte(plan.key.kind))
		buf = binary.LittleEndian.AppendUint64(buf, w.off)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(plan.data)))
		buf = binary.LittleEndian.AppendUint32(buf, plan.crc)
		w.write(plan.data)
		w.write(buf[len(buf)-4:])
	}
	buf = binary.AppendUvarint(buf, uint64(n))
	return append(buf, tried...)
}

func (p *Part) readZstdDicts(payload []byte, required bool) error {
	r := reader{buf: payload}
	n := r.uvarint()
	if n > zdictMaxRegion/zdictMinSize || n > uint64(len(r.buf)/22) || (n > 0) != required || required && !p.HasBlobTier() {
		return ErrCorrupt
	}
	s := &zdictState{entries: make([]ZstdDictEntry, n)}
	var end uint64
	for i := range s.entries {
		id := r.bytes(4)
		path := r.uvarint()
		fields := r.bytes(17)
		if r.bad || path >= uint64(len(p.paths)) {
			return ErrCorrupt
		}
		e := ZstdDictEntry{
			ID:     binary.LittleEndian.Uint32(id),
			PathID: uint32(path),
			Kind:   vec.Kind(fields[0]),
			Off:    binary.LittleEndian.Uint64(fields[1:]),
			Len:    binary.LittleEndian.Uint32(fields[9:]),
			CRC32C: binary.LittleEndian.Uint32(fields[13:]),
		}
		if e.ID == 0 || e.Kind != vec.KindString && e.Kind != vec.KindVariant || e.Len < zdictMinSize || e.Len > zdictMaxSize ||
			e.Off < headerSize || e.Off > uint64(p.dirsOff) || uint64(e.Len)+4 > uint64(p.dirsOff)-e.Off ||
			i > 0 && e.Off != end || e.Off < p.blob.tier.ColdOff+p.blob.tier.ColdLen {
			return ErrCorrupt
		}
		for _, prev := range s.entries[:i] {
			if prev.ID == e.ID || prev.PathID == e.PathID && prev.Kind == e.Kind {
				return ErrCorrupt
			}
		}
		end = e.Off + uint64(e.Len) + 4
		s.entries[i] = e
		if end-s.entries[0].Off > zdictMaxRegion {
			return ErrCorrupt
		}
	}
	count := r.uvarint()
	if r.bad || count > uint64(len(p.paths)) || count > uint64(len(r.buf)/2) || n+count == 0 {
		return ErrCorrupt
	}
	if count > 0 {
		s.tried = make(map[uint32]uint64, count)
	}
	for range count {
		path, raw := r.uvarint(), r.uvarint()
		if r.bad || path >= uint64(len(p.paths)) || raw < zdictMinRawBytes || s.tried[uint32(path)] != 0 {
			return ErrCorrupt
		}
		s.tried[uint32(path)] = raw
	}
	if len(r.buf) != 0 {
		return ErrCorrupt
	}
	p.zdicts = s
	return nil
}

func (s *zdictState) size() uint64 {
	last := s.entries[len(s.entries)-1]
	return last.Off + uint64(last.Len) + 4 - s.entries[0].Off
}

func (s *zdictState) dictionary(data []byte, e ZstdDictEntry) []byte {
	off := e.Off - s.entries[0].Off
	return data[off : off+uint64(e.Len)]
}

func (s *zdictState) valid(data []byte) bool {
	for _, e := range s.entries {
		off := e.Off - s.entries[0].Off
		b := s.dictionary(data, e)
		if binary.LittleEndian.Uint32(data[off+uint64(e.Len):]) != e.CRC32C ||
			binary.LittleEndian.Uint32(b[4:]) != e.ID || crc32.Checksum(b, castagnoli) != e.CRC32C {
			return false
		}
	}
	return true
}

func (p *Part) loadZstdDicts(ctx context.Context) (*zdictDecoder, error) {
	s := p.zdicts
	off, size := s.entries[0].Off, s.size()
	// Account for the pinned bytes, decoder's private history and entropy
	// tables, and one block and literal buffer per concurrent DecodeAll.
	d := &zdictDecoder{reserved: 2*int64(size) + int64(len(s.entries))*128<<10 + int64(runtime.GOMAXPROCS(0))*384<<10}
	if err := p.memBudget.Reserve(d.reserved, "part.zstd_dicts"); err != nil {
		return nil, err
	}
	defer func() {
		if d.dec == nil {
			d.view.Release()
			p.memBudget.Release(d.reserved)
		}
	}()
	var data []byte
	if p.blocks != nil {
		if off+size > uint64(len(p.blocks)) {
			return nil, ErrCorrupt
		}
		data = p.blocks[off : off+size]
		if !s.valid(data) {
			return nil, ErrCorrupt
		}
	} else {
		if p.source == nil {
			return nil, ErrCorrupt
		}
		mctx, done := partMetaContext(ctx, p.memBudget)
		defer done()
		v, err := pinRangeWithRetry(mctx, p.source, int64(off), int64(size), s.valid)
		if err != nil {
			return nil, err
		}
		d.view, data = v, v.Data
	}
	d.region = data
	dicts := make([][]byte, len(s.entries))
	for i, e := range s.entries {
		dicts[i] = s.dictionary(data, e)
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecodeAllCapLimit(true), zstd.WithDecoderDicts(dicts...))
	if err != nil {
		return nil, ErrCorrupt
	}
	d.dec = dec
	return d, nil
}

// Publish one initializer. Failed pins (including cancelled queries) must
// not poison subsequent reads of an otherwise healthy part.
func (p *Part) zstdDec(ctx context.Context) (*zdictDecoder, error) {
	slot := &p.zdicts.load
	l := slot.Load()
	for l == nil {
		candidate := new(zdictLoader)
		candidate.get = sync.OnceValues(func() (*zdictDecoder, error) { return p.loadZstdDicts(ctx) })
		if slot.CompareAndSwap(nil, candidate) {
			l = candidate
			break
		}
		l = slot.Load()
	}
	d, err := l.get()
	if err != nil {
		slot.CompareAndSwap(l, nil)
		return nil, err
	}
	if p.zdicts.recheck.Load() {
		if !p.zdicts.valid(d.region) {
			return nil, ErrCorrupt
		}
		p.zdicts.recheck.Store(false)
	}
	return d, nil
}

func (p *Part) closeZstdDicts() {
	if l := p.zdicts.load.Swap(nil); l != nil {
		d, err := l.get()
		if err != nil {
			return
		}
		d.dec.Close()
		d.view.Release()
		p.memBudget.Release(d.reserved)
	}
}

func (p *Part) blobDict(ref *ColumnRef, h BlobChunkHeader) (*ZstdDictEntry, error) {
	if h.Codec != blobCodecZstdDict {
		return nil, nil
	}
	if p.zdicts == nil || h.ZdictID == 0 || int(h.ZdictID) > len(p.zdicts.entries) {
		return nil, ErrCorrupt
	}
	e := &p.zdicts.entries[h.ZdictID-1]
	if e.PathID != ref.PathID || e.Kind != ref.Kind {
		return nil, ErrCorrupt
	}
	return e, nil
}

func (d *zdictDecoder) decode(id uint32, src, dst []byte) ([]byte, error) {
	var h zstd.Header
	if h.Decode(src) != nil || h.DictionaryID != id {
		return nil, ErrCorrupt
	}
	return d.dec.DecodeAll(src, dst)
}
