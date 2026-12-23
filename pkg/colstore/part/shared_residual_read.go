package part

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// SharedResidual reports whether the block stores the column as heavy-hitter
// codes of its part dictionary plus a per-block singleton residual sub-chunk.
func (c *ColumnRef) SharedResidual() bool { return !c.bad && c.enc == encSharedResidual }

// parseSharedResidualCodes splits an encSharedResidual payload (after presence)
// into its unpacked sharedCodes (over 0..d.codes, where d.codes is the residual
// sentinel) and the raw residual sub-chunk bytes without decoding residuals.
func parseSharedResidualCodes(codesBuf []uint32, chunk []byte, count int, limit uint64) (codes []uint32, resBytes []byte, ok bool) {
	codesLen, n := binary.Uvarint(chunk)
	if n <= 0 || codesLen > uint64(len(chunk)-n) {
		return codesBuf, nil, false
	}
	codesSrc := chunk[n : n+int(codesLen)]
	resBytes = chunk[n+int(codesLen):]
	codes, ok = readSharedCodes(codesBuf, codesSrc, count, limit)
	if !ok {
		return codes, nil, false
	}

	return codes, resBytes, true
}

// decodeResidualSubChunk decodes the residual sub-chunk of an encSharedResidual
// chunk: uvarint(resCount) + appendInts(resLens) + appendBlob(resData).
func decodeResidualSubChunk(resBytes []byte, maxCount int, dec *decodeScratch) (resCount int, resLens []int64, resData []byte, err error) {
	rc64, m := binary.Uvarint(resBytes)
	if m <= 0 || rc64 == 0 || rc64 > uint64(maxCount) {
		return 0, nil, nil, ErrCorrupt
	}
	resCount = int(rc64)
	resLens, rest, err := readInts(dec.ints, resBytes[m:], resCount, dec)
	if err != nil {
		return 0, nil, nil, err
	}
	dec.ints = resLens
	if !nonNegative(resLens) {
		return 0, nil, nil, ErrCorrupt
	}
	resData, tail, _, err := readBlob(rest, &dec.zbuf)
	if err != nil || len(tail) != 0 {
		return 0, nil, nil, ErrCorrupt
	}
	var total uint64
	for _, l := range resLens {
		total += uint64(l)
	}
	if total != uint64(len(resData)) {
		return 0, nil, nil, ErrCorrupt
	}

	return resCount, resLens, resData, nil
}

// decodeSharedResidual fills dst with the strings of an encSharedResidual
// column, combining heavy-hitter lookups from d with per-block residuals.
func (b *Block) decodeSharedResidual(ref *ColumnRef, chunk []byte, sparse bool, rows int, dst *vec.Column) error {
	d, ok := b.part.Dictionary(ref.PathID)
	if !ok {
		return ErrCorrupt
	}
	sentinel := uint32(d.codes)
	codes, resBytes, ok := parseSharedResidualCodes(b.d.codes32, chunk, ref.Count, uint64(sentinel)+1)
	b.d.codes32 = codes
	if !ok {
		return ErrCorrupt
	}
	resCount, resLens, resData, err := decodeResidualSubChunk(resBytes, ref.Count, b.d)
	if err != nil {
		return err
	}
	foundRes := 0
	for _, c := range codes {
		if c == sentinel {
			foundRes++
		}
	}
	if foundRes != resCount {
		return ErrCorrupt
	}
	heavyCount := ref.Count - resCount
	if heavyCount > 0 {
		d.Ahead(heavyCount)
		if d.data != nil && d.readAhead != nil && !d.asked.Load() {
			heavy := b.picks[:0]
			for _, c := range codes {
				if c != sentinel {
					heavy = append(heavy, c)
				}
			}
			b.picks = heavy
			b.spans = d.aheadOf(heavy, b.spans)
		}
	}

	return d.fillWithResidualsContext(b.context(), dst, codes, sentinel, resLens, resData, sparse, rows)
}

func (d *Dictionary) fillWithResidualsContext(ctx context.Context, dst *vec.Column, codes []uint32, sentinel uint32, resLens []int64, resData []byte, sparse bool, rows int) error {
	if d.data != nil {
		return d.fillWithResiduals(dst, codes, sentinel, resLens, resData, sparse, rows)
	}
	if d.source == nil {
		return ErrCorrupt
	}
	if err := d.ensureMeta(ctx); err != nil {
		return err
	}
	// Collect non-sentinel codes for batch resolution.
	var heavy []uint32
	for _, c := range codes {
		if c != sentinel {
			heavy = append(heavy, c)
		}
	}
	if len(heavy) == 0 {
		return fillResidualsOnly(dst, resLens, resData, sparse, rows)
	}
	if d.shouldPinWholeData(heavy) {
		for attempt := range 2 {
			view, err := d.pinDataZone(ctx)
			if err != nil {
				return err
			}
			var v Dictionary
			d.initBoundView(&v, view.Data)
			err = v.fillWithResiduals(dst, codes, sentinel, resLens, resData, sparse, rows)
			view.Release()
			if err == nil {
				return nil
			}
			if attempt == 0 && err == ErrCorrupt {
				if inv, ok := d.source.(RangeInvalidator); ok {
					inv.InvalidateRange(int64(d.off), int64(d.dataLen))

					continue
				}
			}

			return err
		}

		return ErrCorrupt
	}
	resolved, err := d.resolveCodesRemote(ctx, heavy)
	if err != nil {
		return err
	}
	data := dst.Data[:0]
	dst.Offsets = grow(dst.Offsets, rows+1)
	offsets := dst.Offsets
	nextCode, nextHeavy, nextRes, resOff := 0, 0, 0, uint64(0)
	for row := 0; row < rows; row++ {
		offsets[row] = uint32(len(data))
		if sparse && !dst.Valid.Get(row) {
			continue
		}
		c := codes[nextCode]
		nextCode++
		if c == sentinel {
			l := uint64(resLens[nextRes])
			data = append(data, resData[resOff:resOff+l]...)
			resOff += l
			nextRes++
		} else {
			u := resolved.codePos[nextHeavy]
			nextHeavy++
			data = append(data, resolved.data[resolved.offs[u]:resolved.offs[u+1]]...)
		}
	}
	if len(data) > maxSectionSize {
		return ErrCorrupt
	}
	offsets[rows] = uint32(len(data))
	dst.Data, dst.Layout = data, vec.Flat

	return nil
}

func fillResidualsOnly(dst *vec.Column, resLens []int64, resData []byte, sparse bool, rows int) error {
	dst.Data = append(dst.Data[:0], resData...)
	dst.Offsets = grow(dst.Offsets, rows+1)
	off := uint64(0)
	next := 0
	for row := 0; row < rows; row++ {
		dst.Offsets[row] = uint32(off)
		if sparse && !dst.Valid.Get(row) {
			continue
		}
		off += uint64(resLens[next])
		next++
	}
	dst.Offsets[rows] = uint32(off)
	dst.Layout = vec.Flat

	return nil
}

func (d *Dictionary) fillWithResiduals(dst *vec.Column, codes []uint32, sentinel uint32, resLens []int64, resData []byte, sparse bool, rows int) error {
	if err := d.ensureMeta(context.Background()); err != nil {
		return err
	}
	if d.compactExc {
		return d.fillCompactExcWithResiduals(dst, codes, sentinel, resLens, resData, sparse, rows)
	}
	holes := d.liveLen != 0
	if holes && !d.checkedLive() {
		return ErrCorrupt
	}
	plain := d.reader.lead == 0
	if need := (len(codes)-len(resLens))*d.reader.stride + len(resData); cap(dst.Data) < need {
		dst.Data = make([]byte, 0, need)
	}
	data := dst.Data[:0]
	dst.Offsets = grow(dst.Offsets, rows+1)
	offsets := dst.Offsets
	r, stride := &d.reader, d.reader.stride
	slot, span := uint64(r.slot), uint64(r.slot+7)/8+8
	prev, from, to := ^uint32(0), 0, 0
	next, nextRes, resOff := 0, 0, uint64(0)
	for row := 0; row < rows; row++ {
		offsets[row] = uint32(len(data))
		if sparse && !dst.Valid.Get(row) {
			continue
		}
		code := codes[next]
		next++
		if code == sentinel {
			l := uint64(resLens[nextRes])
			data = append(data, resData[resOff:resOff+l]...)
			resOff += l
			nextRes++

			continue
		}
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

func (d *Dictionary) fillCompactExcWithResiduals(dst *vec.Column, codes []uint32, sentinel uint32, resLens []int64, resData []byte, sparse bool, rows int) error {
	holes := d.liveLen != 0
	if holes && !d.checkedLive() {
		return ErrCorrupt
	}
	if !d.checkedExcBitmap() {
		return ErrCorrupt
	}
	n := len(codes)
	if need := (n-len(resLens))*d.reader.stride + len(resData); cap(dst.Data) < need {
		dst.Data = make([]byte, 0, need)
	}
	dst.Offsets = grow(dst.Offsets, rows+1)
	offsets := dst.Offsets

	type excRef struct {
		excIdx uint32
		pos    uint32
	}
	const residualTag = uint32(0x80000000)
	if uint64(d.reader.count) >= uint64(residualTag) {
		return ErrCorrupt
	}
	slotOrExc := make([]uint32, n)
	var excRefs []excRef
	for k, code := range codes {
		if code == sentinel {
			slotOrExc[k] = residualTag

			continue
		}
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
			// Store ^(uniq-1), which is strictly > residualTag since uniq <= n <= 65536.
			slotOrExc[er.pos] = ^(uniq - 1)
		}
	}

	r, stride := &d.reader, d.reader.stride
	slot, span := uint64(r.slot), uint64(r.slot+7)/8+8
	data := dst.Data[:0]
	next, nextRes, resOff := 0, 0, uint64(0)
	for row := 0; row < rows; row++ {
		offsets[row] = uint32(len(data))
		if sparse && !dst.Valid.Get(row) {
			continue
		}
		v := slotOrExc[next]
		next++
		switch {
		case v == residualTag:
			l := uint64(resLens[nextRes])
			data = append(data, resData[resOff:resOff+l]...)
			resOff += l
			nextRes++
		case v > residualTag:
			u := ^v
			data = append(data, excData[excOffs[u]:excOffs[u+1]]...)
		default:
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

// findSharedResidual is FindEqual for an encSharedResidual column. It probes
// the part dictionary first: when want is found (code < H), it scans only
// sharedCodes and skips decompressing the residual sub-chunk completely because
// heavy hitters and block residuals are disjoint. Only when !found in the
// dictionary does it inspect the residual sub-chunk.
func (b *Block) findSharedResidual(ref *ColumnRef, want []byte, dst []uint32) ([]uint32, bool, error) {
	d, ok := b.part.Dictionary(ref.PathID)
	if !ok {
		return dst, false, ErrCorrupt
	}
	code, found, err := d.FindContext(b.context(), want)
	if err != nil {
		return dst, false, err
	}
	chunk, err := b.chunk(ref)
	if err != nil {
		return dst, false, err
	}
	b.present.Kind, b.present.Rows, b.present.Layout, b.present.Valid = ref.Kind, b.Rows, vec.Flat, nil
	if ref.flags&flagSparse != 0 {
		if chunk, err = b.readColPresence(ref, chunk, ref.Count, &b.present); err != nil {
			return dst, false, err
		}
	}
	sentinel := uint32(d.codes)
	codes, resBytes, ok := parseSharedResidualCodes(b.d.codes32, chunk, ref.Count, uint64(sentinel)+1)
	b.d.codes32 = codes
	if !ok {
		return dst, false, ErrCorrupt
	}
	from := len(dst)
	if found {
		for i, c := range codes {
			if c == code {
				dst = append(dst, uint32(i))
			}
		}
	} else {
		resCount, resLens, resData, err := decodeResidualSubChunk(resBytes, ref.Count, b.d)
		if err != nil {
			return dst, false, err
		}
		resOrd := 0
		resOff := uint64(0)
		for i, c := range codes {
			if c != sentinel {
				continue
			}
			if resOrd >= resCount {
				return dst[:from], false, ErrCorrupt
			}
			l := uint64(resLens[resOrd])
			if bytes.Equal(resData[resOff:resOff+l], want) {
				dst = append(dst, uint32(i))
			}
			resOff += l
			resOrd++
		}
		if resOrd != resCount {
			return dst[:from], false, ErrCorrupt
		}
	}
	if b.present.Valid == nil || len(dst) == from {
		return dst, true, nil
	}
	rows := b.positions(b.present.Valid)
	for i, v := range dst[from:] {
		dst[from+i] = rows[v]
	}

	return dst, true, nil
}

// aheadSharedResidualRows advises dictionary pages for non-sentinel picked rows
// of an encSharedResidual column.
func (b *Block) aheadSharedResidualRows(ref *ColumnRef, rows []uint32) error {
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
	chunk, err := b.chunk(ref)
	if err != nil {
		return err
	}
	b.present.Kind, b.present.Rows, b.present.Layout, b.present.Valid = ref.Kind, b.Rows, vec.Flat, nil
	if ref.flags&flagSparse != 0 {
		if chunk, err = b.readColPresence(ref, chunk, ref.Count, &b.present); err != nil {
			return err
		}
	}
	codesLen, n := binary.Uvarint(chunk)
	if n <= 0 || codesLen > uint64(len(chunk)-n) {
		return ErrCorrupt
	}
	codesSrc := chunk[n : n+int(codesLen)]
	picked := append(b.pos[:0], rows...)
	slices.Sort(picked)
	picked = slices.Compact(picked)
	b.pos = picked
	codes := b.picks[:0]
	for _, row := range picked {
		r := int(row)
		if r >= b.Rows || !b.present.IsValid(r) {
			continue
		}
		if b.present.Valid != nil {
			r = b.present.Valid.Rank(r)
		}
		codes = append(codes, uint32(r))
	}
	sentinel := uint32(d.codes)
	if !b.pickCodes(codes, codesSrc, ref.Count, uint64(sentinel)+1) {
		return ErrCorrupt
	}
	heavy := codes[:0]
	for _, c := range codes {
		if c != sentinel {
			heavy = append(heavy, c)
		}
	}
	b.picks = heavy
	if len(heavy) > 0 {
		b.spans = d.aheadOf(heavy, b.spans)
	}

	return nil
}

// decodeSharedResidualRows decodes only the listed rows of an encSharedResidual
// column, skipping residual sub-chunk decompression completely when every
// selected row is a heavy hitter.
func (b *Block) decodeSharedResidualRows(ref *ColumnRef, rows []uint32, dst *vec.Column) error {
	d, ok := b.part.Dictionary(ref.PathID)
	if !ok {
		return ErrCorrupt
	}
	chunk, err := b.chunk(ref)
	if err != nil {
		return err
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, b.Rows, vec.Flat, nil
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
	if ref.flags&flagSparse != 0 {
		if chunk, err = b.readColPresence(ref, chunk, ref.Count, dst); err != nil {
			return err
		}
	}
	codesLen, n := binary.Uvarint(chunk)
	if n <= 0 || codesLen > uint64(len(chunk)-n) {
		return ErrCorrupt
	}
	codesSrc := chunk[n : n+int(codesLen)]
	resBytes := chunk[n+int(codesLen):]

	picked := append(b.pos[:0], rows...)
	slices.Sort(picked)
	picked = slices.Compact(picked)
	b.pos = picked

	valIdxs := make([]uint32, 0, len(picked))
	codes := b.picks[:0]
	for _, row := range picked {
		r := int(row)
		if r >= b.Rows || !dst.IsValid(r) {
			continue
		}
		if dst.Valid != nil {
			r = dst.Valid.Rank(r)
		}
		valIdxs = append(valIdxs, uint32(r))
		codes = append(codes, uint32(r))
	}
	b.picks = codes
	sentinel := uint32(d.codes)
	if !b.pickCodes(codes, codesSrc, ref.Count, uint64(sentinel)+1) {
		return ErrCorrupt
	}

	hasResidual := false
	for _, c := range codes {
		if c == sentinel {
			hasResidual = true

			break
		}
	}
	if !hasResidual {
		// Fast path: skip decompressing the residual sub-chunk completely.
		if d.data == nil {
			return d.decodeRowsRemote(b.context(), picked, codes, dst, b.Rows)
		}
		b.spans = d.aheadOf(codes, b.spans)
		data := dst.Data[:0]
		dst.Offsets = grow(dst.Offsets, b.Rows+1)
		offsets := dst.Offsets
		var cur *excPageCursor
		if d.compactExc {
			cur = excPageCursors.Get().(*excPageCursor)
			defer putExcCursor(cur)
		}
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
			if d.compactExc {
				i, err := d.index(codes[next])
				if err != nil {
					return err
				}
				if data, err = d.entryCompact(data, i, cur); err != nil {
					return err
				}
			} else if data, err = d.Value(data, codes[next]); err != nil {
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

	// At least one picked row is a residual: unpack all codes to map each
	// picked residual value index to its ordinal inside the residual sub-chunk.
	allCodes, ok := readSharedCodes(b.d.codes32, codesSrc, ref.Count, uint64(sentinel)+1)
	b.d.codes32 = allCodes
	if !ok {
		return ErrCorrupt
	}
	resCount, resLens, resData, err := decodeResidualSubChunk(resBytes, ref.Count, b.d)
	if err != nil {
		return err
	}
	// Precompute cumulative byte offsets for each residual ordinal.
	resOffs := make([]uint32, resCount+1)
	for i, l := range resLens {
		resOffs[i+1] = resOffs[i] + uint32(l)
	}
	// Compute residual ordinal for each picked residual in one pass over allCodes.
	pickedResOrd := make([]uint32, len(valIdxs))
	pIdx, resOrd := 0, 0
	for vIdx, c := range allCodes {
		if pIdx < len(valIdxs) && uint32(vIdx) == valIdxs[pIdx] {
			if c == sentinel {
				if resOrd >= resCount {
					return ErrCorrupt
				}
				pickedResOrd[pIdx] = uint32(resOrd)
			}
			pIdx++
		}
		if c == sentinel {
			resOrd++
		}
	}
	if resOrd != resCount {
		return ErrCorrupt
	}

	// Resolve heavy picked codes (remote or local).
	if d.data == nil {
		var heavy []uint32
		for _, c := range codes {
			if c != sentinel {
				heavy = append(heavy, c)
			}
		}
		var resolved resolvedDictValues
		if len(heavy) > 0 {
			if err := d.ensureMeta(b.context()); err != nil {
				return err
			}
			resolved, err = d.resolveCodesRemote(b.context(), heavy)
			if err != nil {
				return err
			}
		}
		data := dst.Data[:0]
		dst.Offsets = grow(dst.Offsets, b.Rows+1)
		offsets := dst.Offsets
		at, next, nextHeavy := 0, 0, 0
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
			if codes[next] == sentinel {
				ord := pickedResOrd[next]
				data = append(data, resData[resOffs[ord]:resOffs[ord+1]]...)
			} else {
				u := resolved.codePos[nextHeavy]
				nextHeavy++
				data = append(data, resolved.data[resolved.offs[u]:resolved.offs[u+1]]...)
			}
			next++
		}
		for ; at <= b.Rows; at++ {
			offsets[at] = uint32(len(data))
		}
		dst.Data = data

		return nil
	}

	var heavy []uint32
	for _, c := range codes {
		if c != sentinel {
			heavy = append(heavy, c)
		}
	}
	if len(heavy) > 0 {
		b.spans = d.aheadOf(heavy, b.spans)
	}
	var cur *excPageCursor
	if d.compactExc {
		cur = excPageCursors.Get().(*excPageCursor)
		defer putExcCursor(cur)
	}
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
		if codes[next] == sentinel {
			ord := pickedResOrd[next]
			data = append(data, resData[resOffs[ord]:resOffs[ord+1]]...)
		} else if d.compactExc {
			i, err := d.index(codes[next])
			if err != nil {
				return err
			}
			if data, err = d.entryCompact(data, i, cur); err != nil {
				return err
			}
		} else if data, err = d.Value(data, codes[next]); err != nil {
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

// sharedResidualDataSize estimates the decoded bytes of an encSharedResidual
// column from its chunk header without decompressing its residual payload.
func (b *Block) sharedResidualDataSize(ref *ColumnRef) (resCount int, resRawLen uint32, ok bool) {
	chunk, err := b.span(ref.off, ref.length)
	if err != nil {
		return 0, 0, false
	}
	chunk, ok = skipInlinePresence(ref, chunk)
	if !ok {
		return 0, 0, false
	}
	codesLen, n := binary.Uvarint(chunk)
	if n <= 0 || codesLen > uint64(len(chunk)-n) {
		return 0, 0, false
	}
	res := chunk[n+int(codesLen):]
	rc, m := binary.Uvarint(res)
	if m <= 0 || rc == 0 || rc > uint64(ref.Count) {
		return 0, 0, false
	}
	res, ok = skipInts(res[m:], int(rc))
	if !ok {
		return 0, 0, false
	}
	_, rawLen, ok := skipBlob(res)
	if !ok {
		return 0, 0, false
	}

	return int(rc), rawLen, true
}
