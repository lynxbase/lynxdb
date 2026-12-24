package part

import (
	"cmp"
	"context"
	"encoding/binary"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// sharedAhead makes a block ask for its dictionary whole when its strings,
// each on a page of its own at worst, may lie on more than one page in this
// many of the dictionary's.
const sharedAhead = 4

// Shared reports whether the block stores the column as codes of the part
// dictionary of its path, which Part.Dictionary returns. Decode turns the
// codes into strings; DecodeShared returns them as they are.
func (c *ColumnRef) Shared() bool { return !c.bad && c.enc == encShared }

// DecodeShared reads a column that the block stores as codes of its part
// dictionary without reading a string: it returns in codes, whose memory it
// reuses, the code of every value in the order of the rows, and fills dst
// with which rows hold a value, as DecodePresence does. Equal codes of one
// part are equal strings, the codes order as the bytes of their strings do,
// and all are below the Len of the dictionary, so that values can be
// counted, grouped and compared by code inside a part; codes of different
// parts have nothing in common.
func (b *Block) DecodeShared(ref *ColumnRef, dst *vec.Column, codes []uint32) ([]uint32, error) {
	if !ref.Shared() {
		return codes, ErrCorrupt
	}
	d, ok := b.part.Dictionary(ref.PathID)
	if !ok {
		return codes, ErrCorrupt
	}
	chunk, err := b.chunk(ref)
	if err != nil {
		return codes, err
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, b.Rows, vec.Flat, nil
	if ref.flags&flagSparse != 0 {
		if chunk, err = b.readColPresence(ref, chunk, ref.Count, dst); err != nil {
			return codes, err
		}
	}
	if codes, ok = readSharedCodes(codes, chunk, ref.Count, uint64(d.codes)); !ok {
		return codes, ErrCorrupt
	}

	return codes, nil
}

// decodeShared fills dst with the strings of a shared column, whose codes
// chunk holds.
func (b *Block) decodeShared(ref *ColumnRef, chunk []byte, sparse bool, rows int, dst *vec.Column) error {
	d, ok := b.part.Dictionary(ref.PathID)
	if !ok {
		return ErrCorrupt
	}
	codes, ok := readSharedCodes(b.d.codes32, chunk, ref.Count, uint64(d.codes))
	b.d.codes32 = codes
	if !ok {
		return ErrCorrupt
	}
	d.Ahead(ref.Count)
	if d.data != nil && d.readAhead != nil && !d.asked.Load() {
		b.spans = d.aheadOf(codes, b.spans)
	}

	return d.fillContext(b.context(), dst, codes, sparse, rows)
}

// fill makes dst hold the strings of codes: one for every row of rows, or
// with sparse set one for every row that dst.Valid marks.
func (d *Dictionary) fill(dst *vec.Column, codes []uint32, sparse bool, rows int) error {
	if err := d.ensureMeta(context.Background()); err != nil {
		return err
	}
	if d.compactExc {
		return d.fillCompactExc(dst, codes, sparse, rows)
	}
	if need := len(codes) * d.reader.stride; cap(dst.Data) < need {
		dst.Data = make([]byte, 0, need)
	}
	data := dst.Data[:0]
	dst.Offsets = grow(dst.Offsets, rows+1)
	offsets := dst.Offsets
	if d.liveLen == 0 && d.exceptions == 0 && len(codes) <= rows && (d.readAhead == nil || d.asked.Load()) {
		// The strings lie all over the dictionary, each a miss of the
		// processor's cache. Reading a word at either end of every slot
		// first, into memory that the offsets take below, lets the misses
		// of many strings be served at once and not one after another.
		// Guard against cold un-advised MADV_RANDOM mappings so scattered
		// slot touches never trigger a 4 KiB page-fault storm.
		slot, last := uint64(d.reader.slot), uint64(d.reader.slot+7)/8
		for i, code := range codes {
			at := uint64(code) * slot >> 3
			offsets[i] = binary.LittleEndian.Uint32(d.data[at:]) ^ binary.LittleEndian.Uint32(d.data[at+last:])
		}
	}
	// The string of the code before lies from from to to.
	prev, from, to := ^uint32(0), 0, 0
	next := 0
	// Strings that are all of the one length, packed, are unpacked where
	// they lie once their pages are checked, and the bits that tell which
	// codes have a string are checked for the whole block at once.
	plain, holes := d.reader.lead == 0, d.liveLen != 0
	if holes && !d.checkedLive() {
		return ErrCorrupt
	}
	r, stride := &d.reader, d.reader.stride
	slot, span := uint64(r.slot), uint64(r.slot+7)/8+8
	for row := 0; row < rows; row++ {
		offsets[row] = uint32(len(data))
		if sparse && !dst.Valid.Get(row) {
			continue
		}
		code := codes[next]
		next++
		start := len(data)
		if code == prev {
			data = append(data, data[from:to]...)
			prev, from, to = code, start, len(data)

			continue
		}
		i, ok := int(code), int(code) < d.stored
		if holes {
			i, ok = d.rank(code)
		}
		if !ok {
			return ErrCorrupt
		}
		if plain {
			at := uint64(i) * slot >> 3
			if !d.checked(at, min(span, d.slotsLen-at)) {
				return ErrCorrupt
			}
			if cap(data)-start < stride {
				data = slices.Grow(data, stride)
			}
			data = data[:start+stride]
			r.put(data[start:], i, i+1)
		} else {
			var err error
			if data, err = d.entry(data, i); err != nil {
				return err
			}
		}
		prev, from, to = code, start, len(data)
	}
	if len(data) > maxSectionSize {
		return ErrCorrupt
	}
	offsets[rows] = uint32(len(data))
	dst.Data, dst.Layout = data, vec.Flat

	return nil
}

// fillCompactExc decodes codes from a compact-exception dictionary, resolving
// referenced exception strings in sorted exception-page order so every touched
// 16 KiB exception page is decompressed at most once per block.
func (d *Dictionary) fillCompactExc(dst *vec.Column, codes []uint32, sparse bool, rows int) error {
	holes := d.liveLen != 0
	if holes && !d.checkedLive() {
		return ErrCorrupt
	}
	if !d.checkedExcBitmap() {
		return ErrCorrupt
	}
	n := len(codes)
	if need := n * d.reader.stride; cap(dst.Data) < need {
		dst.Data = make([]byte, 0, need)
	}
	dst.Offsets = grow(dst.Offsets, rows+1)
	offsets := dst.Offsets

	type excRef struct {
		excIdx uint32
		pos    uint32
	}
	slotOrExc := make([]uint32, n)
	var excRefs []excRef
	for k, code := range codes {
		i, ok := int(code), int(code) < d.stored
		if holes {
			i, ok = d.rank(code)
		}
		if !ok {
			return ErrCorrupt
		}
		isExc, rank := d.excRankUnchecked(i)
		if isExc {
			excRefs = append(excRefs, excRef{excIdx: uint32(rank), pos: uint32(k)})
		} else {
			packedIdx := i - rank
			if packedIdx < 0 || packedIdx >= d.reader.count {
				return ErrCorrupt
			}
			slotOrExc[k] = uint32(packedIdx)
		}
	}

	var excData []byte
	var excOffs []uint32
	if len(excRefs) > 0 {
		slices.SortFunc(excRefs, func(a, b excRef) int { return cmp.Compare(a.excIdx, b.excIdx) })
		cur := excPageCursors.Get().(*excPageCursor)
		defer putExcCursor(cur)
		excOffs = append(excOffs, 0)
		var uniq uint32
		for idx, er := range excRefs {
			if idx == 0 || er.excIdx != excRefs[idx-1].excIdx {
				var err error
				excData, err = d.exceptionCompact(excData, int(er.excIdx), cur)
				if err != nil {
					return err
				}
				excOffs = append(excOffs, uint32(len(excData)))
				uniq++
			}
			slotOrExc[er.pos] = ^(uniq - 1)
		}
	}

	r, stride := &d.reader, d.reader.stride
	slot, span := uint64(r.slot), uint64(r.slot+7)/8+8
	data := dst.Data[:0]
	next := 0
	for row := 0; row < rows; row++ {
		offsets[row] = uint32(len(data))
		if sparse && !dst.Valid.Get(row) {
			continue
		}
		v := slotOrExc[next]
		next++
		if int32(v) < 0 {
			u := ^v
			data = append(data, excData[excOffs[u]:excOffs[u+1]]...)
		} else {
			packedIdx := int(v)
			if r.slot > 0 {
				at := uint64(packedIdx) * slot >> 3
				if !d.checked(at, min(span, d.slotsLen-at)) {
					return ErrCorrupt
				}
			} else if !d.checked(0, d.slotsLen) {
				return ErrCorrupt
			}
			start := len(data)
			if cap(data)-start < stride {
				data = slices.Grow(data, stride)
			}
			data = data[:start+stride]
			r.put(data[start:], packedIdx, packedIdx+1)
		}
	}
	if len(data) > maxSectionSize {
		return ErrCorrupt
	}
	offsets[rows] = uint32(len(data))
	dst.Data, dst.Layout = data, vec.Flat

	return nil
}

// pickedCodes returns the codes of the values that the rows listed hold of
// the shared column of ref, whose dictionary is d, in the order of the rows,
// which it sorts and returns without those listed twice. It fills dst with
// which rows hold a value, and reads the codes of the listed rows alone
// where the block packs them.
func (b *Block) pickedCodes(ref *ColumnRef, d *Dictionary, rows []uint32, dst *vec.Column) (picked, codes []uint32, err error) {
	chunk, err := b.chunk(ref)
	if err != nil {
		return nil, nil, err
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, b.Rows, vec.Flat, nil
	if ref.flags&flagSparse != 0 {
		if chunk, err = b.readColPresence(ref, chunk, ref.Count, dst); err != nil {
			return nil, nil, err
		}
	}
	picked = append(b.pos[:0], rows...)
	slices.Sort(picked)
	picked = slices.Compact(picked)
	b.pos = picked
	// The number of the value of each row among those of the column.
	codes = b.picks[:0]
	for _, row := range picked {
		r := int(row)
		if r >= b.Rows || !dst.IsValid(r) {
			continue
		}
		if dst.Valid != nil {
			r = dst.Valid.Rank(r)
		}
		codes = append(codes, uint32(r))
	}
	b.picks = codes
	if !b.pickCodes(codes, chunk, ref.Count, uint64(d.codes)) {
		return nil, nil, ErrCorrupt
	}

	return picked, codes, nil
}

// pickCodes replaces each of values, numbers of values of a column of count
// values, by the code that the codes section src holds for it, all of which
// are below limit, and reports whether the section is sound.
func (b *Block) pickCodes(values []uint32, src []byte, count int, limit uint64) bool {
	if len(src) < 2 {
		return false
	}
	base, n := binary.Uvarint(src[1:])
	if n <= 0 || base >= limit {
		return false
	}
	if src[0] != sharedPacked {
		// Runs are read whole: they are few.
		all, ok := readSharedCodes(b.d.codes32, src, count, limit)
		b.d.codes32 = all
		for i, v := range values {
			if ok = ok && int(v) < len(all); !ok {
				return false
			}
			values[i] = all[v]
		}

		return ok
	}
	src = src[1+n:]
	if len(src) == 0 || src[0] == 0 || src[0] > 32 || len(src)-1 != packedSize(count, uint(src[0])) {
		return false
	}
	width := uint(src[0])
	src = src[1:]
	mask := uint64(1)<<width - 1
	var tail [16]byte
	for i, v := range values {
		if int(v) >= count {
			return false
		}
		bit := uint(v) * width
		pos := int(bit >> 3)
		word := src[pos:]
		if len(word) < 8 {
			clear(tail[:])
			copy(tail[:], word)
			word = tail[:]
		}
		code := binary.LittleEndian.Uint64(word)>>(bit&7)&mask + base
		if code >= limit {
			return false
		}
		values[i] = uint32(code)
	}

	return true
}

// AheadRows asks for the pages of the part dictionary that DecodeRows reads
// for the rows listed of a column that the block stores as codes. A caller
// about to read several such columns asks for all of them first, so that
// their pages come together and not column after column.
func (b *Block) AheadRows(ref *ColumnRef, rows []uint32) error {
	if ref.SharedResidual() {
		return b.aheadSharedResidualRows(ref, rows)
	}
	if !ref.Shared() {
		return nil
	}
	d, ok := b.part.Dictionary(ref.PathID)
	if !ok {
		return ErrCorrupt
	}
	if (d.readAhead == nil && d.source == nil) || d.asked.Load() {
		return nil
	}
	if ref.flags&flagSparse != 0 {
		if err := b.DecodePresence(ref, &b.present); err != nil {
			return err
		}
		held := false
		for _, row := range rows {
			if int(row) < b.Rows && b.present.IsValid(int(row)) {
				held = true

				break
			}
		}
		if !held {
			return nil
		}
	}
	_, codes, err := b.pickedCodes(ref, d, rows, &b.present)
	if err != nil {
		return err
	}
	b.spans = d.aheadOf(codes, b.spans)

	return nil
}

// DecodeRows is Decode for the rows listed, in any order: the other rows of
// dst hold an unspecified value. Of a shared column it reads the codes and
// the strings of those rows and no others, so that a few rows cost a few
// pages of the dictionary and not most of them, and asks for those pages
// together before it reads the first. For a small selection, timed and
// packed columns spell only the requested strings.
func (b *Block) DecodeRows(ref *ColumnRef, rows []uint32, dst *vec.Column) error {
	if !ref.bad && ref.Blob() {
		return b.ReadBlobRows(ref, rows, dst)
	}
	if !ref.bad && len(rows) <= b.Rows/4 && (ref.Kind == vec.KindString || ref.Kind == vec.KindVariant) {
		switch ref.enc {
		case encTimed:
			return b.decodeTimedRows(ref, rows, dst)
		case encDict:
			if used, err := b.pickedDictionaryRows(ref, rows, dst); used || err != nil {
				return err
			}
		case encFlat:
			if ref.flags&flagPaged != 0 && ref.Kind == vec.KindString {
				return b.decodePagedRows(ref, rows, dst)
			}
			chunk, err := b.span(ref.off, ref.length)
			if err != nil {
				return err
			}
			if bodyChunk, ok := skipInlinePresence(ref, chunk); ok {
				if body, _, rawLen, ok := packedSection(bodyChunk, ref.Count); ok {
					return b.decodePackedRows(ref, rows, dst, body, rawLen, ref.Count, nil, bodyChunk)
				}
			}
		}
	}
	if ref.SharedResidual() {
		return b.decodeSharedResidualRows(ref, rows, dst)
	}
	if !ref.Shared() {
		return b.Decode(ref, dst)
	}
	d, ok := b.part.Dictionary(ref.PathID)
	if !ok {
		return ErrCorrupt
	}
	picked, codes, err := b.pickedCodes(ref, d, rows, dst)
	if err != nil {
		return err
	}
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
	if d.data == nil {
		return d.decodeRowsRemote(b.context(), picked, codes, dst, b.Rows)
	}
	b.spans = d.aheadOf(codes, b.spans)
	data := dst.Data[:0]
	dst.Offsets = grow(dst.Offsets, b.Rows+1)
	offsets := dst.Offsets
	at, next := 0, 0
	for _, row := range picked {
		r := int(row)
		if r >= b.Rows {
			continue
		}
		for ; at <= r; at++ {
			offsets[at] = uint32(len(data))
		}
		if !dst.IsValid(r) {
			continue
		}
		if data, err = d.Value(data, codes[next]); err != nil {
			return err
		}
		next++
	}
	for ; at <= b.Rows; at++ {
		offsets[at] = uint32(len(data))
	}
	dst.Data = data

	return nil
}

func (d *Dictionary) decodeRowsRemote(ctx context.Context, picked, codes []uint32, dst *vec.Column, rows int) error {
	if d.source == nil {
		return ErrCorrupt
	}
	if len(codes) == 0 {
		dst.Data = dst.Data[:0]
		dst.Offsets = grow(dst.Offsets, rows+1)
		clear(dst.Offsets)

		return nil
	}
	if err := d.ensureMeta(ctx); err != nil {
		return err
	}
	if d.shouldPinWholeData(codes) {
		for attempt := range 2 {
			view, err := d.pinDataZone(ctx)
			if err != nil {
				return err
			}
			var v Dictionary
			d.initBoundView(&v, view.Data)
			data := dst.Data[:0]
			dst.Offsets = grow(dst.Offsets, rows+1)
			offsets := dst.Offsets
			at, next := 0, 0
			var derr error
			for _, row := range picked {
				r := int(row)
				if r >= rows {
					continue
				}
				for ; at <= r; at++ {
					offsets[at] = uint32(len(data))
				}
				if !dst.IsValid(r) {
					continue
				}
				if data, derr = v.Value(data, codes[next]); derr != nil {
					break
				}
				next++
			}
			view.Release()
			if derr == nil {
				for ; at <= rows; at++ {
					offsets[at] = uint32(len(data))
				}
				dst.Data = data

				return nil
			}
			if attempt == 0 && derr == ErrCorrupt {
				if inv, ok := d.source.(RangeInvalidator); ok {
					inv.InvalidateRange(int64(d.off), int64(d.dataLen))

					continue
				}
			}

			return derr
		}

		return ErrCorrupt
	}
	resolved, err := d.resolveCodesRemote(ctx, codes)
	if err != nil {
		return err
	}
	data := dst.Data[:0]
	dst.Offsets = grow(dst.Offsets, rows+1)
	offsets := dst.Offsets
	at, next := 0, 0
	for _, row := range picked {
		r := int(row)
		if r >= rows {
			continue
		}
		for ; at <= r; at++ {
			offsets[at] = uint32(len(data))
		}
		if !dst.IsValid(r) {
			continue
		}
		u := resolved.codePos[next]
		next++
		data = append(data, resolved.data[resolved.offs[u]:resolved.offs[u+1]]...)
	}
	for ; at <= rows; at++ {
		offsets[at] = uint32(len(data))
	}
	dst.Data = data

	return nil
}

// selectedStrings lays out values from a random-access encoding at their
// original row positions. A sparse column numbers only the present values.
func (b *Block) selectedStrings(rows []uint32, dst *vec.Column, appendValue func([]byte, int) []byte) {
	b.pos = append(b.pos[:0], rows...)
	slices.Sort(b.pos)
	b.pos = slices.Compact(b.pos)
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
	dst.Offsets = grow(dst.Offsets, b.Rows+1)
	data := dst.Data[:0]
	at := 0
	for _, row := range b.pos {
		r := int(row)
		if row >= uint32(b.Rows) || !dst.IsValid(r) {
			continue
		}
		for ; at <= r; at++ {
			dst.Offsets[at] = uint32(len(data))
		}
		i := r
		if dst.Valid != nil {
			i = dst.Valid.Rank(r)
		}
		data = appendValue(data, i)
	}
	for ; at <= b.Rows; at++ {
		dst.Offsets[at] = uint32(len(data))
	}
	dst.Data = data
}

// findShared is FindEqual for a shared column: it looks want up in the
// dictionary and the code it has there in the codes of the block.
func (b *Block) findShared(ref *ColumnRef, want []byte, dst []uint32) ([]uint32, bool, error) {
	d, ok := b.part.Dictionary(ref.PathID)
	if !ok {
		return dst, false, ErrCorrupt
	}
	code, found, err := d.FindContext(b.context(), want)
	if err != nil || !found {
		return dst, err == nil, err
	}
	codes, err := b.DecodeShared(ref, &b.present, b.d.codes32)
	b.d.codes32 = codes
	if err != nil {
		return dst, false, err
	}
	from := len(dst)
	for i, c := range codes {
		if c == code {
			dst = append(dst, uint32(i))
		}
	}
	if b.present.Valid == nil || len(dst) == from {
		return dst, true, nil
	}
	// The values found are numbered among the rows that hold one.
	rows := b.positions(b.present.Valid)
	for i, v := range dst[from:] {
		dst[from+i] = rows[v]
	}

	return dst, true, nil
}
