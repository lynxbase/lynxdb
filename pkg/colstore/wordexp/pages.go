package wordexp

import "encoding/binary"

// Pages is the Body values of a block cut into zstd frames of PageValues
// values each, so that a check of a few values decodes only their pages.
// A frame holds the lengths of its values as varints, then the values.
type Pages struct {
	PageValues int
	Frames     [][]byte
}

// cutPages encodes the values of the block in pages of size values.
func cutPages(b *Block, size int, scratch []byte) (Pages, []byte) {
	p := Pages{PageValues: size}
	n := b.Values()
	for lo := 0; lo < n; lo += size {
		hi := min(lo+size, n)
		raw := scratch[:0]
		for v := lo; v < hi; v++ {
			raw = binary.AppendUvarint(raw, uint64(b.Offsets[v+1]-b.Offsets[v]))
		}
		raw = append(raw, b.Data[b.Offsets[lo]:b.Offsets[hi]]...)
		scratch = raw
		p.Frames = append(p.Frames, compress(nil, raw))
	}

	return p, scratch
}

// Bytes returns the size of the frames.
func (p *Pages) Bytes() int {
	n := 0
	for _, f := range p.Frames {
		n += len(f) + uvarintLen(uint64(len(f)))
	}

	return n
}

// page decodes page i into offsets, relative to data, and data.
func (p *Pages) page(i int, offsets []uint32, data []byte) ([]uint32, []byte) {
	raw := decompress(data[:0], p.Frames[i])
	// The lengths come first; the values start where they end.
	n := p.PageValues
	offsets = offsets[:0]
	at := 0
	var total uint32
	offsets = append(offsets, 0)
	for k := 0; k < n && at < len(raw); k++ {
		l, m := binary.Uvarint(raw[at:])
		at += m
		total += uint32(l)
		offsets = append(offsets, total)
		if int(total)+at == len(raw) {
			break
		}
	}
	for i := range offsets {
		offsets[i] += uint32(at)
	}

	return offsets, raw
}
