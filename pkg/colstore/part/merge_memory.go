package part

import (
	"context"
	"encoding/binary"
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// MergeEstimate holds a range's working set and output size so the planner
// can try smaller output blocks without reading the source directories again.
type MergeEstimate struct {
	fixed, perRow, total int64
	partial, widest      int64
}

// Bytes returns the reservation for an output block of up to blockRows
// rows. Growing a column can temporarily hold two backing arrays, and a
// multi-block merge holds the previous full block back to balance a short
// tail.
func (e MergeEstimate) Bytes(blockRows int) int64 {
	if blockRows <= 0 || blockRows > shred.MaxRows {
		blockRows = defaultBlockRows
	}
	out := min(e.perRow*int64(blockRows), e.total)
	held := int64(0)
	if blockRows/4 >= 2 && e.total > out {
		held = out
	}

	return e.fixed + 2*out + held
}

// Fit reduces the output row count only if the ordinary block does not
// fit. A short block can collect all the large values of several inputs.
// Count the variable payloads of both partially consumed boundary blocks
// of each cursor in full. Complete blocks fit at the peak mean row width.
func (e MergeEstimate) Fit(blockRows int, limit int64) (int, int64) {
	if blockRows <= 0 || blockRows > shred.MaxRows {
		blockRows = defaultBlockRows
	}
	if need := e.Bytes(blockRows); need <= limit {
		return blockRows, need
	}
	width := max(e.widest, e.perRow, 1)
	mult := int64(2)
	if blockRows/4 >= 2 {
		mult = 3
	}
	room := (max(limit, e.fixed)-e.fixed)/mult - e.partial
	rows := max(1, min(int64(blockRows), room/width))
	if rows/4 < 2 {
		mult = 2
		room = (max(limit, e.fixed)-e.fixed)/mult - e.partial
		rows = max(1, min(int64(blockRows), room/width))
		if rows/4 >= 2 {
			rows = 7
		}
	}
	out := min(e.total-e.partial, width*rows) + e.partial

	return int(rows), e.fixed + mult*out
}

// EstimateMergeRange estimates the bytes to reserve before merging [lo, hi).
func EstimateMergeRange(srcs []*Part, lo, hi []byte, dictionary bool) (MergeEstimate, error) {
	return EstimateMergeBounds(srcs, KeyBound(lo), KeyBound(hi), dictionary)
}

// EstimateMergeBounds estimates the bytes to reserve before merging [lo, hi).
// Each intersecting part has a cursor. Its buffers follow the physical
// column positions within each kind group, not the paths (mergeCursor.assign).
// Up to two output blocks (active and held) and one decoder scratch area are
// needed per range. Part dictionaries reserve their own bytes when the writer
// plans them.
func EstimateMergeBounds(srcs []*Part, lo, hi Bound, dictionary bool) (MergeEstimate, error) {
	var b Block
	defer b.Release()
	var slots [kindGroups][]mergeSlot
	var estimate MergeEstimate
	var scratch int64
	var widths map[*Dictionary]int64
	for _, p := range srcs {
		if !p.Ordered() {
			return MergeEstimate{}, ErrSortKey
		}
		start, end := p.BlocksInBounds(lo, hi)
		if start == end {
			continue
		}
		p.AdviseDirs(start, end)
		if len(p.dicts) > 0 && widths == nil {
			widths = make(map[*Dictionary]int64)
		}
		for group := range slots {
			clear(slots[group])
			slots[group] = slots[group][:0]
		}
		var events, largest, second int64
		for i := start; i < end; i++ {
			if err := p.OpenBlock(i, &b); err != nil {
				return MergeEstimate{}, err
			}
			var used [kindGroups]int
			var out, sparse, variable, widest int64
			for j := range b.Columns() {
				ref := &b.cols[j]
				if ref.bad {
					return MergeEstimate{}, ErrCorrupt
				}
				group := kindGroup(ref.Kind)
				if used[group] == len(slots[group]) {
					slots[group] = append(slots[group], mergeSlot{})
				}
				slot := &slots[group][used[group]]
				used[group]++
				key := ref.PathID == 0 || slices.Contains(p.sortKey, p.paths[ref.PathID])
				size, err := slot.include(&b, ref, key, dictionary, widths)
				if err != nil {
					return MergeEstimate{}, err
				}
				if size > math.MaxInt64-out {
					return MergeEstimate{}, ErrCorrupt
				}
				out += size
				// Fixed-width values, constants and dictionary entries have
				// a per-value bound. Flat strings may vary arbitrarily.
				if ref.enc == encFlat && (ref.Kind == vec.KindString || ref.Kind == vec.KindVariant) || ref.enc == encTimed || ref.enc == encSharedResidual {
					variable += size
				} else {
					widest += (size + int64(ref.Count) - 1) / int64(ref.Count)
				}
				scratch = max(scratch, slot.payload+int64(b.Rows)*32)
				if ref.flags&flagSparse != 0 {
					sparse += int64(min(ref.Count, eventWindowRows))
				}
			}
			width := int64(2)
			if len(b.cols) > 1<<16 {
				width = 8
			}
			events = max(events, width*min(sparse, max(maxWindowEvents, int64(len(b.cols))))+8*int64(min(b.Rows, eventWindowRows)+1))
			// Scale the output to the requested row limit. A short input
			// block can be followed by other blocks in the same output.
			if out > math.MaxInt64-estimate.total || out > math.MaxInt64-int64(b.Rows) {
				return MergeEstimate{}, ErrCorrupt
			}
			if variable > largest {
				second, largest = largest, variable
			} else {
				second = max(second, variable)
			}
			estimate.widest = max(estimate.widest, widest)
			estimate.total += out
			estimate.perRow = max(estimate.perRow, (out+int64(b.Rows)-1)/int64(b.Rows))
		}
		estimate.partial += largest + second
		// Slots, path mapping and optional dictionary lookup arrays.
		estimate.fixed += events + int64(len(p.paths))*128 + 4096
		for _, group := range slots {
			for _, slot := range group {
				estimate.fixed += slot.values + slot.presence + slot.payload + slot.codes + 512
			}
		}
		if estimate.fixed < 0 || estimate.total > (math.MaxInt64-estimate.fixed-scratch)/2 || max(estimate.perRow, estimate.widest) > math.MaxInt64/shred.MaxRows {
			return MergeEstimate{}, ErrCorrupt
		}
	}

	estimate.fixed += scratch
	return estimate, nil
}

type mergeSlot struct {
	values, presence, payload, codes int64
}

// include records the high-water capacities of one decoded column and
// returns the size of its values when expanded into the output batch.
func (s *mergeSlot) include(b *Block, ref *ColumnRef, key, dictionary bool, widths map[*Dictionary]int64) (int64, error) {
	n := ref.Count
	if key {
		n = b.Rows
	}
	count := int64(ref.Count)
	var out int64
	if ref.flags&flagSparse != 0 {
		s.presence = max(s.presence, 8*int64(vec.BitmapWords(b.Rows)))
		out = 4 * count
	}
	if ref.Const() {
		n = 1
	}
	switch ref.Kind {
	case vec.KindNull:
		return out, nil
	case vec.KindBool:
		s.values = max(s.values, 8*int64(vec.BitmapWords(n)))
		return out + count, nil
	case vec.KindInt, vec.KindFloat:
		s.values = max(s.values, 8*int64(n))
		return out + 8*count, nil
	}

	size := int64(b.dataSize(ref))
	if ref.Blob() {
		_, t, err := b.blobTableFor(ref)
		if err != nil {
			return 0, err
		}
		size = int64(t.rawBytes())
		if size > math.MaxUint32 {
			return 0, ErrCorrupt
		}
	}
	expanded := size
	switch ref.enc {
	case encConst:
		expanded *= count
	case encShared, encSharedResidual:
		d, ok := b.part.Dictionary(ref.PathID)
		if !ok {
			return 0, ErrCorrupt
		}
		// Exception strings are not constrained by the packed stride.
		if d.exceptions != 0 {
			width, ok := widths[d]
			if !ok {
				var err error
				if width, err = d.widestEntry(); err != nil {
					return 0, err
				}
				widths[d] = width
			}
			if ref.enc == encSharedResidual {
				if rc, rawLen, ok := b.sharedResidualDataSize(ref); ok {
					size = min(maxSectionSize, width*int64(ref.Count-rc)+int64(rawLen))
				} else {
					size = min(maxSectionSize, width*count)
				}
			} else {
				size = min(maxSectionSize, width*count)
			}
			expanded = size
		}
	case encDict:
		head, err := b.headSpan(ref)
		if err != nil {
			return 0, err
		}
		chunk, ok := skipInlinePresence(ref, head)
		entries, used := binary.Uvarint(chunk)
		if !ok || used <= 0 || entries < 2 || entries > maxDictSize {
			return 0, ErrCorrupt
		}
		// The output repeats dictionary entries. Read just their lengths,
		// without decompressing their text or unpacking the row codes.
		lengths, _, err := readInts(b.d.ints, chunk[used:], int(entries), b.d)
		if err != nil {
			return 0, err
		}
		b.d.ints = lengths
		longest := slices.Max(lengths)
		if longest < 0 || longest > size {
			return 0, ErrCorrupt
		}
		expanded = longest * count
		s.codes = max(s.codes, 3*int64(n))
		n = int(entries)
	}
	s.values = max(s.values, 4*int64(n+1))
	if size != 0 {
		s.payload = max(s.payload, int64(bufSize(bufClass(int(size)))))
	}
	if dictionary && !key && ref.Kind == vec.KindString {
		// A dictionary plan may instead hold a code and a local number
		// for each value in the cursor.
		s.codes = max(s.codes, 8*count)
	}
	return out + 4*count + expanded, nil
}

// widestEntry reads just the ends of the dictionary's exception strings.
func (d *Dictionary) widestEntry() (int64, error) {
	if d.exceptions == 0 {
		return int64(d.reader.stride), nil
	}
	if d.data == nil {
		return d.widestEntryRemote(context.Background())
	}
	if d.compactExc {
		off := d.slotsLen + d.excBitmapLen + 4
		if !d.checked(off, 4) {
			return 0, ErrCorrupt
		}
		maxLen := uint64(binary.LittleEndian.Uint32(d.data[off:]))
		if maxLen > maxSectionSize {
			return 0, ErrCorrupt
		}

		return max(int64(d.reader.stride), int64(maxLen)), nil
	}
	offset, length := d.slotsLen+4*uint64(d.exceptions), 4*(uint64(d.exceptions)+1)
	if !d.checked(offset, length) {
		return 0, ErrCorrupt
	}
	ends := d.data[offset : offset+length]
	limit := d.slotsLen + d.exceptLen - offset - length
	widest := int64(d.reader.stride)
	for len(ends) >= 8 {
		from, to := binary.LittleEndian.Uint32(ends), binary.LittleEndian.Uint32(ends[4:])
		if from > to || uint64(to) > limit {
			return 0, ErrCorrupt
		}
		widest = max(widest, int64(to-from))
		ends = ends[4:]
	}

	return widest, nil
}
