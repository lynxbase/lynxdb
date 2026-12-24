package parquetpage

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"
)

// Thrift Compact Protocol wire type IDs.
const (
	tcStop      = 0
	tcBoolTrue  = 1
	tcBoolFalse = 2
	tcByte      = 3
	tcI16       = 4
	tcI32       = 5
	tcI64       = 6
	tcDouble    = 7
	tcBinary    = 8
	tcList      = 9
	tcSet       = 10
	tcMap       = 11
	tcStruct    = 12
	tcUUID      = 13

	maxThriftSkipDepth = 16
)

// decodePageHeaderBytes decodes a Parquet Thrift Compact PageHeader directly
// from buf with zero reflection and zero heap allocations (skipping Statistics
// and any unknown fields without allocating slices). Returns exact bytes read.
func decodePageHeaderBytes(buf []byte, hdr *format.PageHeader) (int, error) {
	hdr.Type = 0
	hdr.UncompressedPageSize = 0
	hdr.CompressedPageSize = 0
	hdr.CRC = 0
	hdr.DataPageHeader.Valid = false
	hdr.IndexPageHeader.Valid = false
	hdr.DictionaryPageHeader.Valid = false
	hdr.DataPageHeaderV2.Valid = false
	r := compactByteCursor{buf: buf}
	var fieldID int16
	var seenType, seenUncomp, seenComp bool

	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		fieldID = fid

		switch fid {
		case 1: // Type (I32)
			if ftype != tcI32 {
				return 0, fmt.Errorf("%w: unexpected PageHeader.Type wire type %d", ErrCorruptPage, ftype)
			}
			v, err := r.readI32()
			if err != nil {
				return 0, err
			}
			hdr.Type = format.PageType(v)
			seenType = true

		case 2: // UncompressedPageSize (I32)
			if ftype != tcI32 {
				return 0, fmt.Errorf("%w: unexpected UncompressedPageSize wire type %d", ErrCorruptPage, ftype)
			}
			v, err := r.readI32()
			if err != nil {
				return 0, err
			}
			hdr.UncompressedPageSize = v
			seenUncomp = true

		case 3: // CompressedPageSize (I32)
			if ftype != tcI32 {
				return 0, fmt.Errorf("%w: unexpected CompressedPageSize wire type %d", ErrCorruptPage, ftype)
			}
			v, err := r.readI32()
			if err != nil {
				return 0, err
			}
			hdr.CompressedPageSize = v
			seenComp = true

		case 4: // CRC (I32)
			if ftype != tcI32 {
				return 0, fmt.Errorf("%w: unexpected CRC wire type %d", ErrCorruptPage, ftype)
			}
			v, err := r.readI32()
			if err != nil {
				return 0, err
			}
			hdr.CRC = v

		case 5: // DataPageHeader (STRUCT)
			if ftype != tcStruct {
				return 0, ErrCorruptPage
			}
			hdr.DataPageHeader.V.NumValues = 0
			hdr.DataPageHeader.V.Encoding = 0
			hdr.DataPageHeader.V.DefinitionLevelEncoding = 0
			hdr.DataPageHeader.V.RepetitionLevelEncoding = 0
			if err := r.readDataPageHeaderV1(&hdr.DataPageHeader.V); err != nil {
				return 0, err
			}
			hdr.DataPageHeader.Valid = true

		case 6: // IndexPageHeader (STRUCT)
			if ftype != tcStruct {
				return 0, ErrCorruptPage
			}
			if err := r.skipStruct(0); err != nil {
				return 0, err
			}
			hdr.IndexPageHeader.Valid = true

		case 7: // DictionaryPageHeader (STRUCT)
			if ftype != tcStruct {
				return 0, ErrCorruptPage
			}
			hdr.DictionaryPageHeader.V = format.DictionaryPageHeader{}
			if err := r.readDictPageHeader(&hdr.DictionaryPageHeader.V); err != nil {
				return 0, err
			}
			hdr.DictionaryPageHeader.Valid = true

		case 8: // DataPageHeaderV2 (STRUCT)
			if ftype != tcStruct {
				return 0, ErrCorruptPage
			}
			hdr.DataPageHeaderV2.V.NumValues = 0
			hdr.DataPageHeaderV2.V.NumNulls = 0
			hdr.DataPageHeaderV2.V.NumRows = 0
			hdr.DataPageHeaderV2.V.Encoding = 0
			hdr.DataPageHeaderV2.V.DefinitionLevelsByteLength = 0
			hdr.DataPageHeaderV2.V.RepetitionLevelsByteLength = 0
			hdr.DataPageHeaderV2.V.IsCompressed = thrift.Null[bool]{}
			if err := r.readDataPageHeaderV2(&hdr.DataPageHeaderV2.V); err != nil {
				return 0, err
			}
			hdr.DataPageHeaderV2.Valid = true

		default:
			if err := r.skipField(ftype, 0); err != nil {
				return 0, err
			}
		}
	}

	if !seenType || !seenUncomp || !seenComp {
		return 0, fmt.Errorf("%w: incomplete PageHeader", ErrCorruptPage)
	}

	return r.pos, nil
}

type compactByteCursor struct {
	buf []byte
	pos int
}

func (r *compactByteCursor) readByte() (byte, error) {
	if r.pos >= len(r.buf) {
		return 0, io.ErrUnexpectedEOF
	}
	b := r.buf[r.pos]
	r.pos++

	return b, nil
}

func (r *compactByteCursor) readUvarint() (uint64, error) {
	u, n := binary.Uvarint(r.buf[r.pos:])
	if n <= 0 {
		if n == 0 {
			return 0, io.ErrUnexpectedEOF
		}

		return 0, ErrCorruptPage
	}
	r.pos += n

	return u, nil
}

func (r *compactByteCursor) readVarint() (int64, error) {
	v, n := binary.Varint(r.buf[r.pos:])
	if n <= 0 {
		if n == 0 {
			return 0, io.ErrUnexpectedEOF
		}

		return 0, ErrCorruptPage
	}
	r.pos += n

	return v, nil
}

func (r *compactByteCursor) readI16() (int16, error) {
	v, err := r.readVarint()
	if err != nil {
		return 0, err
	}
	if v < math.MinInt16 || v > math.MaxInt16 {
		return 0, ErrCorruptPage
	}

	return int16(v), nil
}

func (r *compactByteCursor) readI32() (int32, error) {
	v, err := r.readVarint()
	if err != nil {
		return 0, err
	}
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, ErrCorruptPage
	}

	return int32(v), nil
}

func (r *compactByteCursor) readField(prevID int16) (fid int16, ftype byte, ok bool, err error) {
	b, err := r.readByte()
	if err != nil {
		return 0, 0, false, err
	}
	if b == tcStop {
		return 0, 0, false, nil
	}
	delta := int16(b >> 4)
	ftype = b & 0x0F
	if delta != 0 {
		return prevID + delta, ftype, true, nil
	}
	fid, err = r.readI16()
	if err != nil {
		return 0, 0, false, err
	}

	return fid, ftype, true, nil
}

func (r *compactByteCursor) readDataPageHeaderV1(out *format.DataPageHeader) error {
	var fieldID int16
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fieldID = fid
		switch fid {
		case 1:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumValues = v
		case 2:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.Encoding = format.Encoding(v)
		case 3:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.DefinitionLevelEncoding = format.Encoding(v)
		case 4:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.RepetitionLevelEncoding = format.Encoding(v)
		default:
			if err := r.skipField(ftype, 0); err != nil {
				return err
			}
		}
	}
}

func (r *compactByteCursor) readDictPageHeader(out *format.DictionaryPageHeader) error {
	var fieldID int16
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fieldID = fid
		switch fid {
		case 1:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumValues = v
		case 2:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.Encoding = format.Encoding(v)
		case 3:
			switch ftype {
			case tcBoolTrue:
				out.IsSorted = true
			case tcBoolFalse:
				out.IsSorted = false
			default:
				return fmt.Errorf("%w: invalid bool field type %d", ErrCorruptPage, ftype)
			}
		default:
			if err := r.skipField(ftype, 0); err != nil {
				return err
			}
		}
	}
}

func (r *compactByteCursor) readDataPageHeaderV2(out *format.DataPageHeaderV2) error {
	var fieldID int16
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fieldID = fid
		switch fid {
		case 1:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumValues = v
		case 2:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumNulls = v
		case 3:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumRows = v
		case 4:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.Encoding = format.Encoding(v)
		case 5:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.DefinitionLevelsByteLength = v
		case 6:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.RepetitionLevelsByteLength = v
		case 7:
			switch ftype {
			case tcBoolTrue:
				out.IsCompressed = thrift.Null[bool]{V: true, Valid: true}
			case tcBoolFalse:
				out.IsCompressed = thrift.Null[bool]{V: false, Valid: true}
			default:
				return fmt.Errorf("%w: invalid v2 IsCompressed wire type %d", ErrCorruptPage, ftype)
			}
		default:
			if err := r.skipField(ftype, 0); err != nil {
				return err
			}
		}
	}
}

func (r *compactByteCursor) skipStruct(depth int) error {
	if depth >= maxThriftSkipDepth {
		return fmt.Errorf("%w: thrift nesting depth exceeded", ErrCorruptPage)
	}
	var fieldID int16
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fieldID = fid
		if err := r.skipField(ftype, depth+1); err != nil {
			return err
		}
	}
}

func (r *compactByteCursor) skipField(ftype byte, depth int) error {
	switch ftype {
	case tcBoolTrue, tcBoolFalse:
		return nil // struct boolean fields carry their value in the type nibble
	default:
		return r.skipValue(ftype, depth)
	}
}

func (r *compactByteCursor) skipValue(vtype byte, depth int) error {
	if depth > maxThriftSkipDepth {
		return fmt.Errorf("%w: thrift nesting depth exceeded", ErrCorruptPage)
	}
	switch vtype {
	case tcBoolTrue, tcBoolFalse, tcByte:
		_, err := r.readByte()

		return err
	case tcI16, tcI32, tcI64:
		_, err := r.readVarint()

		return err
	case tcDouble:
		if r.pos+8 > len(r.buf) {
			return io.ErrUnexpectedEOF
		}
		r.pos += 8

		return nil
	case tcUUID:
		if r.pos+16 > len(r.buf) {
			return io.ErrUnexpectedEOF
		}
		r.pos += 16

		return nil
	case tcBinary:
		n, err := r.readUvarint()
		if err != nil {
			return err
		}
		if n > uint64(len(r.buf)-r.pos) {
			return io.ErrUnexpectedEOF
		}
		r.pos += int(n)

		return nil
	case tcList, tcSet:
		b, err := r.readByte()
		if err != nil {
			return err
		}
		size := uint64(b >> 4)
		elemType := b & 0x0F
		if size == 0x0F {
			size, err = r.readUvarint()
			if err != nil {
				return err
			}
		}
		if size > uint64(len(r.buf)-r.pos) {
			return io.ErrUnexpectedEOF
		}
		for range size {
			if err := r.skipValue(elemType, depth+1); err != nil {
				return err
			}
		}

		return nil
	case tcMap:
		size, err := r.readUvarint()
		if err != nil {
			return err
		}
		if size == 0 {
			return nil
		}
		b, err := r.readByte()
		if err != nil {
			return err
		}
		if size > uint64(len(r.buf)-r.pos) {
			return io.ErrUnexpectedEOF
		}
		ktype, vtype := b>>4, b&0x0F
		for range size {
			if err := r.skipValue(ktype, depth+1); err != nil {
				return err
			}
			if err := r.skipValue(vtype, depth+1); err != nil {
				return err
			}
		}

		return nil
	case tcStruct:
		return r.skipStruct(depth + 1)
	default:
		return fmt.Errorf("%w: unknown thrift compact wire type %d", ErrCorruptPage, vtype)
	}
}

// decodePageHeaderStream decodes a Parquet Thrift Compact PageHeader from cr
// with zero reflection and zero heap allocations. Fast path peeks directly into
// cr.br's internal buffer; falls back to streaming byte-by-byte for large headers.
func decodePageHeaderStream(cr *countingBufReader, hdr *format.PageHeader) (int64, error) {
	// Fast path: peek up to buffered bytes (typically 64 KiB) and parse directly
	// from the slice with zero interface calls or per-byte method overhead.
	if avail := cr.br.Buffered(); avail > 0 {
		if peeked, err := cr.br.Peek(avail); err == nil {
			if n, derr := decodePageHeaderBytes(peeked, hdr); derr == nil {
				if err := cr.discard(n); err != nil {
					return 0, err
				}

				return int64(n), nil
			}
		}
	}
	// Refill peek window (up to 4 KiB covers 99.9% of headers including stats).
	peekN := min(4096, cr.br.Size())
	if peeked, err := cr.br.Peek(peekN); len(peeked) > 0 && (err == nil || err == io.EOF) {
		if n, derr := decodePageHeaderBytes(peeked, hdr); derr == nil {
			if err := cr.discard(n); err != nil {
				return 0, err
			}

			return int64(n), nil
		}
	}

	// Slow path for unusually large PageHeaders (> 4 KiB Statistics): stream via
	// compactStreamCursor with zero allocation.
	before := cr.n
	sr := compactStreamCursor{cr: cr}
	if err := sr.readPageHeader(hdr); err != nil {
		return 0, err
	}

	return cr.n - before, nil
}

type compactStreamCursor struct {
	cr *countingBufReader
}

func (r *compactStreamCursor) readByte() (byte, error) { return r.cr.ReadByte() }

func (r *compactStreamCursor) readUvarint() (uint64, error) { return binary.ReadUvarint(r.cr) }

func (r *compactStreamCursor) readVarint() (int64, error) { return binary.ReadVarint(r.cr) }

func (r *compactStreamCursor) readI16() (int16, error) {
	v, err := r.readVarint()
	if err != nil {
		return 0, err
	}
	if v < math.MinInt16 || v > math.MaxInt16 {
		return 0, fmt.Errorf("%w: thrift i16 out of range", ErrCorruptPage)
	}

	return int16(v), nil
}

func (r *compactStreamCursor) readI32() (int32, error) {
	v, err := r.readVarint()
	if err != nil {
		return 0, err
	}
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, fmt.Errorf("%w: thrift i32 out of range", ErrCorruptPage)
	}

	return int32(v), nil
}

func (r *compactStreamCursor) readField(prevID int16) (fid int16, ftype byte, ok bool, err error) {
	b, err := r.readByte()
	if err != nil {
		return 0, 0, false, err
	}
	if b == tcStop {
		return 0, 0, false, nil
	}
	delta := int16(b >> 4)
	ftype = b & 0x0F
	if delta != 0 {
		return prevID + delta, ftype, true, nil
	}
	fid, err = r.readI16()
	if err != nil {
		return 0, 0, false, err
	}

	return fid, ftype, true, nil
}

func (r *compactStreamCursor) readPageHeader(hdr *format.PageHeader) error {
	*hdr = format.PageHeader{}
	var fieldID int16
	var seenType, seenUncomp, seenComp bool
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		fieldID = fid
		switch fid {
		case 1:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			hdr.Type = format.PageType(v)
			seenType = true
		case 2:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			hdr.UncompressedPageSize = v
			seenUncomp = true
		case 3:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			hdr.CompressedPageSize = v
			seenComp = true
		case 4:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			hdr.CRC = v
		case 5:
			var sub format.DataPageHeader
			if err := r.readDataPageHeaderV1(&sub); err != nil {
				return err
			}
			hdr.DataPageHeader = thrift.Null[format.DataPageHeader]{V: sub, Valid: true}
		case 6:
			if err := r.skipStruct(0); err != nil {
				return err
			}
			hdr.IndexPageHeader = thrift.Null[format.IndexPageHeader]{Valid: true}
		case 7:
			var sub format.DictionaryPageHeader
			if err := r.readDictPageHeader(&sub); err != nil {
				return err
			}
			hdr.DictionaryPageHeader = thrift.Null[format.DictionaryPageHeader]{V: sub, Valid: true}
		case 8:
			var sub format.DataPageHeaderV2
			if err := r.readDataPageHeaderV2(&sub); err != nil {
				return err
			}
			hdr.DataPageHeaderV2 = thrift.Null[format.DataPageHeaderV2]{V: sub, Valid: true}
		default:
			if err := r.skipField(ftype, 0); err != nil {
				return err
			}
		}
	}
	if !seenType || !seenUncomp || !seenComp {
		return fmt.Errorf("%w: incomplete PageHeader", ErrCorruptPage)
	}

	return nil
}

func (r *compactStreamCursor) readDataPageHeaderV1(out *format.DataPageHeader) error {
	var fieldID int16
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fieldID = fid
		switch fid {
		case 1:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumValues = v
		case 2:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.Encoding = format.Encoding(v)
		case 3:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.DefinitionLevelEncoding = format.Encoding(v)
		case 4:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.RepetitionLevelEncoding = format.Encoding(v)
		default:
			if err := r.skipField(ftype, 0); err != nil {
				return err
			}
		}
	}
}

func (r *compactStreamCursor) readDictPageHeader(out *format.DictionaryPageHeader) error {
	var fieldID int16
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fieldID = fid
		switch fid {
		case 1:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumValues = v
		case 2:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.Encoding = format.Encoding(v)
		case 3:
			switch ftype {
			case tcBoolTrue:
				out.IsSorted = true
			case tcBoolFalse:
				out.IsSorted = false
			default:
				return fmt.Errorf("%w: invalid bool wire type %d", ErrCorruptPage, ftype)
			}
		default:
			if err := r.skipField(ftype, 0); err != nil {
				return err
			}
		}
	}
}

func (r *compactStreamCursor) readDataPageHeaderV2(out *format.DataPageHeaderV2) error {
	var fieldID int16
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fieldID = fid
		switch fid {
		case 1:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumValues = v
		case 2:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumNulls = v
		case 3:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.NumRows = v
		case 4:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.Encoding = format.Encoding(v)
		case 5:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.DefinitionLevelsByteLength = v
		case 6:
			v, err := r.readI32()
			if err != nil {
				return err
			}
			out.RepetitionLevelsByteLength = v
		case 7:
			switch ftype {
			case tcBoolTrue:
				out.IsCompressed = thrift.Null[bool]{V: true, Valid: true}
			case tcBoolFalse:
				out.IsCompressed = thrift.Null[bool]{V: false, Valid: true}
			default:
				return fmt.Errorf("%w: invalid v2 IsCompressed wire type %d", ErrCorruptPage, ftype)
			}
		default:
			if err := r.skipField(ftype, 0); err != nil {
				return err
			}
		}
	}
}

func (r *compactStreamCursor) skipStruct(depth int) error {
	if depth >= maxThriftSkipDepth {
		return fmt.Errorf("%w: thrift nesting depth exceeded", ErrCorruptPage)
	}
	var fieldID int16
	for {
		fid, ftype, ok, err := r.readField(fieldID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fieldID = fid
		if err := r.skipField(ftype, depth+1); err != nil {
			return err
		}
	}
}

func (r *compactStreamCursor) skipField(ftype byte, depth int) error {
	switch ftype {
	case tcBoolTrue, tcBoolFalse:
		return nil
	default:
		return r.skipValue(ftype, depth)
	}
}

func (r *compactStreamCursor) skipValue(vtype byte, depth int) error {
	if depth > maxThriftSkipDepth {
		return fmt.Errorf("%w: thrift nesting depth exceeded", ErrCorruptPage)
	}
	switch vtype {
	case tcBoolTrue, tcBoolFalse, tcByte:
		_, err := r.readByte()

		return err
	case tcI16, tcI32, tcI64:
		_, err := r.readVarint()

		return err
	case tcDouble:
		return r.cr.discard(8)
	case tcUUID:
		return r.cr.discard(16)
	case tcBinary:
		n, err := r.readUvarint()
		if err != nil {
			return err
		}
		if n > math.MaxInt32 {
			return fmt.Errorf("%w: thrift binary length overflow", ErrCorruptPage)
		}

		return r.cr.discard(int(n))
	case tcList, tcSet:
		b, err := r.readByte()
		if err != nil {
			return err
		}
		size := uint64(b >> 4)
		elemType := b & 0x0F
		if size == 0x0F {
			size, err = r.readUvarint()
			if err != nil {
				return err
			}
		}
		for range size {
			if err := r.skipValue(elemType, depth+1); err != nil {
				return err
			}
		}

		return nil
	case tcMap:
		size, err := r.readUvarint()
		if err != nil {
			return err
		}
		if size == 0 {
			return nil
		}
		b, err := r.readByte()
		if err != nil {
			return err
		}
		ktype, vtype := b>>4, b&0x0F
		for range size {
			if err := r.skipValue(ktype, depth+1); err != nil {
				return err
			}
			if err := r.skipValue(vtype, depth+1); err != nil {
				return err
			}
		}

		return nil
	case tcStruct:
		return r.skipStruct(depth + 1)
	default:
		return fmt.Errorf("%w: unknown thrift compact wire type %d", ErrCorruptPage, vtype)
	}
}
