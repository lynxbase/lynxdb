package parquetpage

import (
	"context"
	"fmt"
	"math"
	"sync"

	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const maxPreserveDictEntries = 65536

// dictTextView holds the converted contiguous string dictionary buffer
// (textData, textOffs) built once per decodedDict for zero-copy vec.Dict
// column bridging.
type dictTextView struct {
	once    sync.Once
	data    []byte
	offsets []uint32
	n       int
	err     error
}

// ensureTextView converts d.raw into a contiguous (data, offsets) string
// dictionary buffer once per row group. For OpString on BYTE_ARRAY, it aliases
// d.raw.data and d.raw.offs directly with zero byte copies.
func (d *decodedDict) ensureTextView(leaf *Leaf, sc *DecodeScratch) ([]byte, []uint32, int, error) {
	d.textView.once.Do(func() {
		n := d.raw.n
		d.textView.n = n
		if n == 0 {
			d.textView.offsets = []uint32{0}

			return
		}
		// Zero-copy fast path: raw UTF-8 BYTE_ARRAY dictionary is already laid out
		// as contiguous (data, offsets) matching vec.Column.
		if leaf.Conv.Op == OpString && leaf.Conv.Physical == format.ByteArray && len(d.raw.offs) >= n+1 {
			d.textView.data = d.raw.data
			d.textView.offsets = d.raw.offs[:n+1]

			return
		}
		var tmp DecodeScratch
		if sc == nil {
			sc = &tmp
		}
		offs := make([]uint32, 1, n+1)
		data := make([]byte, 0, max(len(d.raw.data), n*8))
		for i := 0; i < n; i++ {
			b, err := formatRawAsText(sc, leaf, &d.raw, i)
			if err != nil {
				d.textView.err = err

				return
			}
			data = append(data, b...)
			offs = append(offs, uint32(len(data)))
		}
		d.textView.data = data
		d.textView.offsets = offs
	})

	return d.textView.data, d.textView.offsets, d.textView.n, d.textView.err
}

// formatRawAsText converts element i of raw into its LynxDB text representation,
// matching pkg/ingest/parquet/convert.go bit-for-bit.
func formatRawAsText(sc *DecodeScratch, leaf *Leaf, raw *rawPage, i int) ([]byte, error) {
	var dummy vec.Column
	dummy.Kind = vec.KindString
	dummy.Layout = vec.Flat
	dummy.Rows = 1
	dummy.Offsets = append(dummy.Offsets[:0], 0)
	t := decodeTarget{
		outCol:      &dummy,
		defaultKind: vec.KindString,
	}
	acct := mem.NewAccount(nil, "")
	if err := emitDecodedRawValue(sc, &t, &leaf.Conv, raw, i, 0, &acct); err != nil {
		return nil, err
	}

	return dummy.Data, nil
}

// DecodeDictColumn fetches and decodes only the dictionary page of span into a
// zero-copy vec.Column (Kind: KindString, Layout: Dict, Data/Offsets populated,
// Rows: 0). Used by pure-dictionary pre-filtering to test predicates against
// dictionary entries before fetching any data pages; the decoded dictionary is
// cached in sc/r so subsequent Stage 1/2 decodes reuse it with zero re-reads.
func (r *Reader) DecodeDictColumn(
	ctx context.Context,
	sc *DecodeScratch,
	span lxidx.PageSpan,
) (*vec.Column, bool, error) {
	if r == nil || r.src == nil || r.schema == nil || span.DictLen == 0 {
		return nil, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	leaf, ok := r.schema.Leaf(span.LeafColIdx)
	if !ok || leaf.MaxRepLevel > 0 || leaf.Kind() != vec.KindString {
		return nil, false, nil
	}
	if sc == nil {
		sc = r.scratchPool.Get().(*DecodeScratch)
		defer r.scratchPool.Put(sc)
	}
	budget := r.opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	callAcct := mem.NewAccount(budget, "parquetpage.dict_prefilter")
	defer callAcct.ReleaseAll()

	dk := dictKey{
		rgIdx:   span.RowGroupIdx,
		leafCol: span.LeafColIdx,
		dictOff: span.DictOff,
		dictLen: span.DictLen,
	}
	d := r.lookupDict(sc, dk)
	if d == nil {
		if span.DictOff > math.MaxInt64-uint64(span.DictLen) {
			return nil, false, fmt.Errorf("%w: dictionary offset overflow", ErrCorruptPage)
		}
		off := int64(span.DictOff)
		length := int64(span.DictLen)
		var dictBytes []byte
		var release func()
		if r.direct != nil {
			if off < 0 || off+length > int64(len(r.direct)) {
				return nil, false, fmt.Errorf("%w: dict range [%d,%d) out of bounds", ErrCorruptPage, off, off+length)
			}
			dictBytes = r.direct[off : off+length]
		} else {
			view, err := r.src.PinRange(ctx, off, length)
			if err != nil {
				return nil, false, budget.Check(err)
			}
			if int64(len(view.Data)) != length {
				view.Release()
				if inv, ok := r.src.(part.RangeInvalidator); ok {
					inv.InvalidateRange(off, length)
				}

				return nil, false, fmt.Errorf("%w: short dict PinRange got %d want %d", ErrCorruptPage, len(view.Data), length)
			}
			dictBytes = view.Data
			release = view.Release
		}
		var err error
		d, err = r.decodeDictPage(sc, leaf, format.CompressionCodec(span.Codec), dictBytes, &callAcct)
		if release != nil {
			release()
		}
		if err != nil {
			return nil, false, budget.Check(err)
		}
		if err := r.storeDict(sc, dk, d, &callAcct); err != nil {
			return nil, false, budget.Check(err)
		}
	}
	if d.raw.n == 0 || d.raw.n > maxPreserveDictEntries {
		return nil, false, nil
	}
	data, offs, _, err := d.ensureTextView(leaf, sc)
	if err != nil {
		return nil, false, err
	}

	return &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    0,
		Data:    data,
		Offsets: offs,
	}, true, nil
}

// consumeFlatDictCodesPage packs dictionary indices directly into Codes8 (<= 256
// dict entries) or Codes16 (<= 65536 dict entries) with zero per-row string copies,
// aliasing the cached dictionary's (textData, textOffs).
func consumeFlatDictCodesPage(
	sc *DecodeScratch,
	lp *leafPlan,
	loc lxidx.PageLocation,
	defs []byte,
	numValues int,
	idx []int32,
	rgRows []uint32,
	callAcct *mem.Account,
) error {
	t := lp.target
	c := t.outCol
	d := lp.dict
	dictLen := d.raw.n
	data, offs, _, err := d.ensureTextView(lp.leaf, sc)
	if err != nil {
		return err
	}

	if !t.dictActive {
		t.dictActive = true
		t.dict = d
		c.Layout = vec.Dict
		c.Data = data
		c.Offsets = offs
		if dictLen <= 256 {
			if err := callAcct.ReserveNow(int64(c.Rows)); err != nil {
				return err
			}
			if cap(c.Codes8) < c.Rows {
				c.Codes8 = make([]uint8, c.Rows)
			} else {
				c.Codes8 = c.Codes8[:c.Rows]
				clear(c.Codes8)
			}
			c.Codes16 = c.Codes16[:0]
		} else {
			if err := callAcct.ReserveNow(int64(c.Rows) * 2); err != nil {
				return err
			}
			if cap(c.Codes16) < c.Rows {
				c.Codes16 = make([]uint16, c.Rows)
			} else {
				c.Codes16 = c.Codes16[:c.Rows]
				clear(c.Codes16)
			}
			c.Codes8 = c.Codes8[:0]
		}
	}

	pageStart := loc.FirstRowInRG
	pageEnd := pageStart + uint32(numValues)
	maxDef := uint8(lp.leaf.MaxDefLevel)
	use8 := len(c.Codes8) != 0

	// Fast path: non-nullable page (defs == nil) — direct code copy with zero def-level checks.
	if defs == nil {
		// Contiguous row-range fast path with bounds-check elimination.
		if !t.anyNull && lp.rowCursor < len(rgRows) {
			r0 := rgRows[lp.rowCursor]
			if r0 < pageStart {
				return fmt.Errorf("%w: row %d precedes page start %d", ErrRowOutOfRange, r0, pageStart)
			}
			rem := rgRows[lp.rowCursor:]
			if len(rem) > 0 && rem[len(rem)-1]-r0 == uint32(len(rem)-1) {
				cnt := min(len(rem), int(pageEnd-r0))
				if cnt > 0 {
					localStart := int(r0 - pageStart)
					srcIdx := idx[localStart : localStart+cnt]
					if use8 {
						dst := c.Codes8[lp.rowCursor : lp.rowCursor+cnt]
						_ = dst[cnt-1]
						for i, v := range srcIdx {
							dst[i] = uint8(v)
						}
					} else {
						dst := c.Codes16[lp.rowCursor : lp.rowCursor+cnt]
						_ = dst[cnt-1]
						for i, v := range srcIdx {
							dst[i] = uint16(v)
						}
					}
					lp.rowCursor += cnt
				}

				return nil
			}
		}
		if use8 {
			codes8 := c.Codes8
			for lp.rowCursor < len(rgRows) {
				r := rgRows[lp.rowCursor]
				if r < pageStart {
					return fmt.Errorf("%w: row %d precedes page start %d", ErrRowOutOfRange, r, pageStart)
				}
				if r >= pageEnd {
					break
				}
				local := int(r - pageStart)
				codes8[lp.rowCursor] = uint8(idx[local])
				markValidRow(t, lp.rowCursor)
				lp.rowCursor++
			}
		} else {
			codes16 := c.Codes16
			for lp.rowCursor < len(rgRows) {
				r := rgRows[lp.rowCursor]
				if r < pageStart {
					return fmt.Errorf("%w: row %d precedes page start %d", ErrRowOutOfRange, r, pageStart)
				}
				if r >= pageEnd {
					break
				}
				local := int(r - pageStart)
				codes16[lp.rowCursor] = uint16(idx[local])
				markValidRow(t, lp.rowCursor)
				lp.rowCursor++
			}
		}

		return nil
	}

	// Nullable page: walk def levels to track dense value index alongside target rows.
	valPos := 0
	rowInPage := 0
	for lp.rowCursor < len(rgRows) {
		r := rgRows[lp.rowCursor]
		if r < pageStart {
			return fmt.Errorf("%w: row %d precedes page start %d", ErrRowOutOfRange, r, pageStart)
		}
		if r >= pageEnd {
			break
		}
		targetLocal := int(r - pageStart)
		for rowInPage < targetLocal {
			if defs[rowInPage] == maxDef {
				valPos++
			}
			rowInPage++
		}
		if defs[targetLocal] == maxDef {
			code := idx[valPos]
			if use8 {
				c.Codes8[lp.rowCursor] = uint8(code)
			} else {
				c.Codes16[lp.rowCursor] = uint16(code)
			}
			markValidRow(t, lp.rowCursor)
			valPos++
		} else {
			// Null rows keep code 0, matching pkg/colstore/exec invariant.
			if use8 {
				c.Codes8[lp.rowCursor] = 0
			} else {
				c.Codes16[lp.rowCursor] = 0
			}
			markNullRow(t, lp.rowCursor)
		}
		rowInPage = targetLocal + 1
		lp.rowCursor++
	}

	return nil
}

// demoteDictToFlat materializes rows [0, written) that were packed into
// Codes8/Codes16 into Flat (Data, Offsets) when a subsequent data page in the
// same batch falls back to non-dictionary encoding.
func demoteDictToFlat(t *decodeTarget, written int, callAcct *mem.Account) error {
	c := t.outCol
	dictData := c.Data
	dictOffs := c.Offsets
	use8 := len(c.Codes8) != 0

	if err := callAcct.ReserveNow(int64(c.Rows+1) * 4); err != nil {
		return err
	}
	offs := make([]uint32, 1, c.Rows+1)
	data := make([]byte, 0, written*8)
	for i := 0; i < written; i++ {
		if !t.anyNull || c.Valid.Get(i) {
			var code int
			if use8 {
				code = int(c.Codes8[i])
			} else {
				code = int(c.Codes16[i])
			}
			data = append(data, dictData[dictOffs[code]:dictOffs[code+1]]...)
		}
		offs = append(offs, uint32(len(data)))
	}
	c.Layout = vec.Flat
	c.Data = data
	c.Offsets = offs
	c.Codes8 = c.Codes8[:0]
	c.Codes16 = c.Codes16[:0]
	t.dictActive = false
	t.dict = nil

	return nil
}
