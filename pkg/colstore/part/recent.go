package part

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A compacted keyed part can hold the fields of its most recent rows together.
// Their ordinary block and row numbers remain the identity used by the scan.
const recentRows = 256

var recentMagic = []byte("LXRF")

type recentFields struct {
	off     int
	advised atomic.Bool
	places  []uint64
	data    []byte
	once    sync.Once
	part    atomic.Pointer[Part]
	err     error
}

func (p *Part) readRecent(r *reader, dirsEnd, footer uint64) bool {
	if !bytes.HasPrefix(r.buf, recentMagic) {
		return true
	}
	r.bytes(uint64(len(recentMagic)))
	size, count := r.uvarint(), r.uvarint()
	if r.bad || size == 0 || size > footer-dirsEnd || count == 0 || count > recentRows {
		return false
	}
	f := &recentFields{off: int(footer - size), places: make([]uint64, count), data: p.data[footer-size : footer]}
	for i := range f.places {
		loc := r.uvarint()
		if r.bad || loc>>16 >= uint64(p.NumBlocks()) || i > 0 && loc <= f.places[i-1] {
			return false
		}
		rows, _, _ := p.BlockStats(int(loc >> 16))
		if int(uint16(loc)) >= rows {
			return false
		}
		f.places[i] = loc
	}
	p.recent = f
	return true
}

// RecentCount returns how many of the newest rows have their fields together.
func (p *Part) RecentCount() int {
	if p.recent == nil {
		return 0
	}
	return len(p.recent.places)
}

// RecentPosition returns a row's position in the recent block, if present.
// place is the primary block number followed by its 16 row bits.
func (p *Part) RecentPosition(place uint64) (int, bool) {
	if p.recent == nil {
		return 0, false
	}
	return slices.BinarySearch(p.recent.places, place)
}

// AheadRecent asks the kernel for the fields of a part before other parts'
// recent blocks are opened.
func (p *Part) AheadRecent() {
	if f := p.recent; f != nil && p.readAhead != nil && f.advised.CompareAndSwap(false, true) {
		p.readAhead(f.off, len(f.data))
	}
}

// RecentBlock opens the block containing the fields at RecentPosition.
func (p *Part) RecentBlock() (*Part, error) {
	f := p.recent
	if f == nil {
		return nil, nil
	}
	f.once.Do(func() {
		small, err := Open(f.data)
		if err == nil && (small.NumBlocks() != 1 || small.Rows != uint64(len(f.places)) || small.recent != nil) {
			err = ErrCorrupt
		}
		if err == nil {
			f.part.Store(small)
		}
		f.err = err
	})
	return f.part.Load(), f.err
}

type recentRow struct {
	time  int64
	place uint64
}

func (p *Part) recentRows() ([]recentRow, error) {
	blocks := make([]int, p.NumBlocks())
	for i := range blocks {
		blocks[i] = i
	}
	slices.SortFunc(blocks, func(a, b int) int {
		_, _, x := p.BlockStats(a)
		_, _, y := p.BlockStats(b)
		return cmp.Compare(y, x)
	})
	var rows []recentRow
	var b Block
	var times vec.Column
	for _, block := range blocks {
		_, _, newest := p.BlockStats(block)
		if len(rows) == recentRows && newest < rows[len(rows)-1].time {
			break
		}
		if err := p.OpenBlock(block, &b); err != nil {
			return nil, err
		}
		ref, ok := b.Column(0, vec.KindInt)
		if !ok || ref.Count != b.Rows {
			return nil, ErrCorrupt
		}
		if err := b.Decode(ref, &times); err != nil {
			return nil, err
		}
		prev := len(rows)
		for i := 0; i < b.Rows; i++ {
			ts := times.Int(i)
			if prev == recentRows && ts < rows[prev-1].time {
				continue
			}
			rows = append(rows, recentRow{ts, uint64(block)<<16 | uint64(i)})
		}
		if len(rows) != prev {
			slices.SortFunc(rows, func(a, b recentRow) int {
				return cmp.Or(cmp.Compare(b.time, a.time), cmp.Compare(a.place, b.place))
			})
			rows = rows[:min(len(rows), recentRows)]
		}
	}
	slices.SortFunc(rows, func(a, b recentRow) int { return cmp.Compare(a.place, b.place) })
	return rows, nil
}

// RecentSuffix builds the replacement tail of an unpublished keyed part. It
// retains the original footer and trailer format so older readers see the
// same primary rows. A nil suffix leaves the part untouched.
func (p *Part) RecentSuffix() (int, []byte, error) {
	if len(p.sortKey) == 0 || p.recent != nil || p.NumBlocks() < 2 || p.Rows <= recentRows {
		return 0, nil, nil
	}
	rows, err := p.recentRows()
	if err != nil {
		return 0, nil, err
	}
	payload, err := p.recentPayload(rows)
	if err != nil || len(payload) == 0 {
		return 0, nil, err
	}
	trailer := p.data[len(p.data)-trailerSize:]
	start := int(binary.LittleEndian.Uint64(trailer))
	sz := len(payload)
	primaryFooter := p.data[start : len(p.data)-trailerSize]
	footer := append(bytes.Clone(primaryFooter), recentMagic...)
	footer = binary.AppendUvarint(footer, uint64(sz))
	footer = binary.AppendUvarint(footer, uint64(len(rows)))
	for _, r := range rows {
		footer = binary.AppendUvarint(footer, r.place)
	}
	if sz+len(footer)-len(primaryFooter) > len(p.data)/1024 {
		return 0, nil, nil
	}
	tail := append(payload, footer...)
	t := bytes.Clone(trailer)
	binary.LittleEndian.PutUint64(t, uint64(start+sz))
	binary.LittleEndian.PutUint64(t[8:], uint64(len(footer)))
	binary.LittleEndian.PutUint32(t[16:], crc32.Checksum(footer, castagnoli))
	return start, append(tail, t...), nil
}

// recentPayload encodes the selected fields in physical row order. Bounding
// the uncompressed strings also bounds the scratch retained for large events.
func (p *Part) recentPayload(rows []recentRow) ([]byte, error) {
	batch := shred.NewBatch(shred.Options{})
	var block Block
	var c vec.Column
	var selected []uint32
	totalBytes := 0
	for base := 0; base < len(rows); {
		num := rows[base].place >> 16
		end := base + sort.Search(len(rows)-base, func(i int) bool { return rows[base+i].place>>16 != num })
		if err := p.OpenBlock(int(num), &block); err != nil {
			return nil, err
		}
		selected = selected[:0]
		for _, r := range rows[base:end] {
			selected = append(selected, uint32(uint16(r.place)))
			batch.Times = append(batch.Times, r.time)
		}
		refs := block.Columns()
		timeRef, _ := block.Column(0, vec.KindInt)
		for j := range refs {
			ref := &refs[j]
			if ref == timeRef {
				continue
			}
			if err := block.DecodePresence(ref, &c); err != nil {
				return nil, err
			}
			if !slices.ContainsFunc(selected, func(r uint32) bool { return c.IsValid(int(r)) }) {
				continue
			}
			if err := block.DecodeRows(ref, selected, &c); err != nil {
				return nil, err
			}
			out := batch.Col(p.paths[ref.PathID], ref.Kind)
			for i, row := range selected {
				r := int(row)
				if !c.IsValid(r) {
					continue
				}
				if ref.Kind == vec.KindString || ref.Kind == vec.KindVariant {
					totalBytes += len(c.Bytes(r))
					if totalBytes > 1<<20 {
						return nil, nil
					}
				}
				copyValue(out, &c, r, base+i)
			}
		}
		base = end
	}
	batch.Rows, batch.Bytes = len(rows), totalBytes
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{NoTokenFilter: true, Level: LevelFastest, NoWords: p.noWordPaths()})
	if err := w.WriteBatch(batch); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// noWordPaths returns the paths without words, which the recent fields keep
// so that a search of them skips the same paths.
func (p *Part) noWordPaths() []string {
	var paths []string
	for id, no := range p.noWords {
		if no {
			paths = append(paths, p.paths[id])
		}
	}

	return paths
}
