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

// estimateExactBlockLimit is the maximum total intersecting blocks across all
// source parts in a merge range for which EstimateMergeBounds inspects every
// block directory. Larger ranges sample representative blocks per part (always
// including range boundaries) and apply conservative headroom.
const (
	estimateExactBlockLimit = 64
	estimateSampleBudget    = 128
)

// EstimateMergeBounds estimates the bytes to reserve before merging [lo, hi).
// Each intersecting part has a cursor. Its buffers follow the physical
// column positions within each kind group, not the paths (mergeCursor.assign).
// Up to two output blocks (active and held) and one decoder scratch area are
// needed per range. Part dictionaries reserve their own bytes when the writer
// plans them.
func EstimateMergeBounds(srcs []*Part, lo, hi Bound, dictionary bool) (MergeEstimate, error) {
	return EstimateMergeBoundsWithContext(context.Background(), srcs, lo, hi, dictionary)
}

// EstimateMergeBoundsWithContext estimates the bytes to reserve before merging
// [lo, hi), honoring ctx cancellation between parts and bounding disk
// inspection on ranges spanning many blocks or parts.
func EstimateMergeBoundsWithContext(ctx context.Context, srcs []*Part, lo, hi Bound, dictionary bool) (MergeEstimate, error) {
	type partSpan struct {
		p          *Part
		start, end int
		rows       int64
		maxBytes   uint32
		maxDirLen  uint32
		heaviest   int
	}
	spans := make([]partSpan, 0, len(srcs))
	totalBlocks := 0
	for _, p := range srcs {
		if !p.Ordered() {
			return MergeEstimate{}, ErrSortKey
		}
		start, end := p.BlocksInBounds(lo, hi)
		if start == end {
			continue
		}
		spans = append(spans, partSpan{p: p, start: start, end: end})
		totalBlocks += end - start
	}
	if len(spans) == 0 {
		return MergeEstimate{}, nil
	}

	var b Block
	defer b.Release()
	var slots [kindGroups][]mergeSlot
	var estimate MergeEstimate
	var scratch int64
	var widths map[*Dictionary]int64

	type partStats struct {
		fixed, total, perRow, widest, partial int64
		sampledRows                           int64
	}
	inspectPart := func(p *Part, blockIndices []int, adviseAll bool, start, end int) (partStats, error) {
		if adviseAll {
			p.AdviseDirs(start, end)
		}
		if len(p.dicts) > 0 && widths == nil {
			widths = make(map[*Dictionary]int64)
		}
		for group := range slots {
			clear(slots[group])
			slots[group] = slots[group][:0]
		}
		var ps partStats
		var events, largest, second int64
		for _, i := range blockIndices {
			if err := p.OpenBlock(i, &b); err != nil {
				return partStats{}, err
			}
			var used [kindGroups]int
			var out, sparse, variable, widest int64
			for j := range b.Columns() {
				ref := &b.cols[j]
				if ref.bad {
					return partStats{}, ErrCorrupt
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
					return partStats{}, err
				}
				if size > math.MaxInt64-out {
					return partStats{}, ErrCorrupt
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
			if out > math.MaxInt64-ps.total || out > math.MaxInt64-int64(b.Rows) {
				return partStats{}, ErrCorrupt
			}
			if variable > largest {
				second, largest = largest, variable
			} else {
				second = max(second, variable)
			}
			ps.widest = max(ps.widest, widest)
			ps.total += out
			ps.perRow = max(ps.perRow, (out+int64(b.Rows)-1)/int64(b.Rows))
			ps.sampledRows += int64(b.Rows)
		}
		ps.partial = largest + second
		// Slots, path mapping and optional dictionary lookup arrays.
		ps.fixed = events + int64(len(p.paths))*128 + 4096
		for _, group := range slots {
			for _, slot := range group {
				ps.fixed += slot.values + slot.presence + slot.payload + slot.codes + 512
			}
		}
		if ps.fixed < 0 {
			return partStats{}, ErrCorrupt
		}
		return ps, nil
	}

	foldPart := func(ps partStats) error {
		if ps.fixed < 0 || ps.fixed > math.MaxInt64-estimate.fixed ||
			ps.partial < 0 || ps.partial > math.MaxInt64-estimate.partial ||
			ps.total < 0 || ps.total > math.MaxInt64-estimate.total {
			return ErrCorrupt
		}
		estimate.fixed += ps.fixed
		estimate.partial += ps.partial
		estimate.total += ps.total
		estimate.perRow = max(estimate.perRow, ps.perRow)
		estimate.widest = max(estimate.widest, ps.widest)
		if estimate.fixed < 0 || estimate.total > (math.MaxInt64-estimate.fixed-scratch)/2 || max(estimate.perRow, estimate.widest) > math.MaxInt64/shred.MaxRows {
			return ErrCorrupt
		}
		return nil
	}

	var idxBuf []int
	if totalBlocks <= estimateExactBlockLimit {
		for _, sp := range spans {
			if err := ctx.Err(); err != nil {
				return MergeEstimate{}, err
			}
			idxBuf = idxBuf[:0]
			for i := sp.start; i < sp.end; i++ {
				idxBuf = append(idxBuf, i)
			}
			ps, err := inspectPart(sp.p, idxBuf, true, sp.start, sp.end)
			if err != nil {
				return MergeEstimate{}, err
			}
			if err := foldPart(ps); err != nil {
				return MergeEstimate{}, err
			}
		}
		estimate.fixed += scratch
		return estimate, nil
	}

	// Range exceeds the exact-inspection block limit: collect lightweight
	// in-memory block stats from p.index so sampled estimates scale accurately
	// by exact row counts without reading untouched blocks from disk.
	for i := range spans {
		sp := &spans[i]
		sp.heaviest = sp.start
		for bi := sp.start; bi < sp.end; bi++ {
			rows, _, _ := sp.p.BlockStats(bi)
			sp.rows += int64(rows)
			e := sp.p.index[bi*indexEntrySize:]
			dataLen := binary.LittleEndian.Uint32(e[28:])
			dirLen := binary.LittleEndian.Uint32(e[44:])
			if dataLen > sp.maxBytes || (dataLen == sp.maxBytes && dirLen > sp.maxDirLen) {
				sp.maxBytes = dataLen
				sp.maxDirLen = dirLen
				sp.heaviest = bi
			}
		}
	}

	if len(spans) <= estimateSampleBudget {
		perPart := max(1, estimateSampleBudget/len(spans))
		for _, sp := range spans {
			if err := ctx.Err(); err != nil {
				return MergeEstimate{}, err
			}
			count := sp.end - sp.start
			idxBuf = idxBuf[:0]
			exactPart := count <= perPart
			if exactPart {
				for bi := sp.start; bi < sp.end; bi++ {
					idxBuf = append(idxBuf, bi)
				}
			} else if perPart == 1 {
				idxBuf = append(idxBuf, sp.heaviest)
			} else {
				// Always include range boundaries plus evenly spaced interior blocks.
				idxBuf = append(idxBuf, sp.start)
				for k := 1; k < perPart-1; k++ {
					bi := sp.start + (k*(count-1))/(perPart-1)
					if bi != idxBuf[len(idxBuf)-1] && bi != sp.end-1 {
						idxBuf = append(idxBuf, bi)
					}
				}
				if sp.end-1 != idxBuf[len(idxBuf)-1] {
					idxBuf = append(idxBuf, sp.end-1)
				}
				if !slices.Contains(idxBuf, sp.heaviest) {
					idxBuf[len(idxBuf)/2] = sp.heaviest
				}
			}
			ps, err := inspectPart(sp.p, idxBuf, exactPart, sp.start, sp.end)
			if err != nil {
				return MergeEstimate{}, err
			}
			if !exactPart {
				ps, err = scaleSampledPartStats(ps, sp.rows)
				if err != nil {
					return MergeEstimate{}, err
				}
			}
			if err := foldPart(ps); err != nil {
				return MergeEstimate{}, err
			}
		}
		estimate.fixed += scratch
		return estimate, nil
	}

	// Very wide fan-in (> estimateSampleBudget intersecting parts in one range):
	// sample the heaviest parts (by in-memory compressed block bytes and
	// directory width) plus evenly spaced parts up to estimateSampleBudget,
	// then conservatively bound the remaining parts by the observed peak.
	order := make([]int, len(spans))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		if spans[a].maxBytes != spans[b].maxBytes {
			if spans[a].maxBytes > spans[b].maxBytes {
				return -1
			}
			return 1
		}
		if spans[a].maxDirLen != spans[b].maxDirLen {
			if spans[a].maxDirLen > spans[b].maxDirLen {
				return -1
			}
			return 1
		}
		return a - b
	})
	selected := make([]bool, len(spans))
	topK := estimateSampleBudget / 2
	for _, idx := range order[:topK] {
		selected[idx] = true
	}
	need := estimateSampleBudget - topK
	for k := 0; k < need; k++ {
		idx := (k * len(spans)) / need
		for selected[idx] {
			idx = (idx + 1) % len(spans)
		}
		selected[idx] = true
	}

	var maxFixed, maxPartial, maxPerRow, maxWidest int64
	var unsampledParts int64
	var unsampledRows int64
	for i, sp := range spans {
		if !selected[i] {
			unsampledParts++
			unsampledRows += sp.rows
			continue
		}
		if err := ctx.Err(); err != nil {
			return MergeEstimate{}, err
		}
		idxBuf = append(idxBuf[:0], sp.heaviest)
		ps, err := inspectPart(sp.p, idxBuf, false, sp.start, sp.end)
		if err != nil {
			return MergeEstimate{}, err
		}
		if sp.end-sp.start > 1 {
			ps, err = scaleSampledPartStats(ps, sp.rows)
			if err != nil {
				return MergeEstimate{}, err
			}
		}
		maxFixed = max(maxFixed, ps.fixed)
		maxPartial = max(maxPartial, ps.partial)
		maxPerRow = max(maxPerRow, ps.perRow)
		maxWidest = max(maxWidest, ps.widest)
		if err := foldPart(ps); err != nil {
			return MergeEstimate{}, err
		}
	}
	if unsampledParts > 0 {
		perPartFixed, ok := addEstimateHeadroom(maxFixed)
		if !ok || perPartFixed > math.MaxInt64/unsampledParts {
			return MergeEstimate{}, ErrCorrupt
		}
		perPartPartial, ok := addEstimateHeadroom(maxPartial)
		if !ok || perPartPartial > math.MaxInt64/unsampledParts {
			return MergeEstimate{}, ErrCorrupt
		}
		perRowUpper, ok := addEstimateHeadroom(maxPerRow)
		if !ok {
			return MergeEstimate{}, ErrCorrupt
		}
		widestUpper, ok := addEstimateHeadroom(maxWidest)
		if !ok {
			return MergeEstimate{}, ErrCorrupt
		}
		var extraTotal int64
		if unsampledRows > 0 && perRowUpper > 0 {
			if perRowUpper > math.MaxInt64/unsampledRows {
				return MergeEstimate{}, ErrCorrupt
			}
			extraTotal = perRowUpper * unsampledRows
		}
		if err := foldPart(partStats{
			fixed:   unsampledParts * perPartFixed,
			partial: unsampledParts * perPartPartial,
			total:   extraTotal,
			perRow:  perRowUpper,
			widest:  widestUpper,
		}); err != nil {
			return MergeEstimate{}, err
		}
	}

	estimate.fixed += scratch
	return estimate, nil
}

// addEstimateHeadroom adds a 25% safety margin to a sampled upper-bound metric.
func addEstimateHeadroom(v int64) (int64, bool) {
	if v < 0 {
		return 0, false
	}
	extra := v / 4
	if v > math.MaxInt64-extra {
		return 0, false
	}
	return v + extra, true
}

func scaleSampledPartStats(ps struct {
	fixed, total, perRow, widest, partial int64
	sampledRows                           int64
}, rangeRows int64) (struct {
	fixed, total, perRow, widest, partial int64
	sampledRows                           int64
}, error) {
	scaledTotal := ps.total
	if rangeRows > ps.sampledRows && ps.sampledRows > 0 && ps.total > 0 {
		perRow := (ps.total + ps.sampledRows - 1) / ps.sampledRows
		if perRow > math.MaxInt64/rangeRows {
			return ps, ErrCorrupt
		}
		scaledTotal = max(ps.total, perRow*rangeRows)
	}
	var ok bool
	if ps.fixed, ok = addEstimateHeadroom(ps.fixed); !ok {
		return ps, ErrCorrupt
	}
	if ps.partial, ok = addEstimateHeadroom(ps.partial); !ok {
		return ps, ErrCorrupt
	}
	if ps.perRow, ok = addEstimateHeadroom(ps.perRow); !ok {
		return ps, ErrCorrupt
	}
	if ps.widest, ok = addEstimateHeadroom(ps.widest); !ok {
		return ps, ErrCorrupt
	}
	if ps.total, ok = addEstimateHeadroom(scaledTotal); !ok {
		return ps, ErrCorrupt
	}
	return ps, nil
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

	var size int64
	if ref.enc != encDict {
		size = int64(b.dataSize(ref))
	}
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
		var dictBytes, longest int64
		for _, l := range lengths {
			if l < 0 || l > maxSectionSize || dictBytes > maxSectionSize-l {
				return 0, ErrCorrupt
			}
			dictBytes += l
			if l > longest {
				longest = l
			}
		}
		size = dictBytes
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
