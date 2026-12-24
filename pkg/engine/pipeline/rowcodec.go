package pipeline

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/lynxbase/lynxdb/pkg/event"
)

// RowSchema interns column names to dense uint32 IDs so spilled rows avoid
// repeating column names on disk while supporting dynamic heterogeneous schemas.
type RowSchema struct {
	Names []string
	Index map[string]uint32
}

// NewRowSchema creates an empty RowSchema.
func NewRowSchema() *RowSchema {
	return &RowSchema{Index: make(map[string]uint32)}
}

// Intern returns the dense ID for column name, adding it if new.
func (s *RowSchema) Intern(name string) uint32 {
	if id, ok := s.Index[name]; ok {
		return id
	}
	id := uint32(len(s.Names))
	s.Names = append(s.Names, name)
	s.Index[name] = id
	return id
}

// EncodeBatchRow appends row i of batch b into dst using column IDs from s,
// preserving exact presence vs explicit-null distinction.
func (s *RowSchema) EncodeBatchRow(dst []byte, b *Batch, i int) []byte {
	// Count present columns first.
	present := 0
	for k, col := range b.Columns {
		if i < len(col) && b.IsPresent(k, i) {
			present++
		}
	}
	dst = binary.AppendUvarint(dst, uint64(present))
	for k, col := range b.Columns {
		if i >= len(col) || !b.IsPresent(k, i) {
			continue
		}
		dst = binary.AppendUvarint(dst, uint64(s.Intern(k)))
		dst = AppendEventValue(dst, col[i])
	}
	return dst
}

// EncodeRowMap appends all fields of row into dst using column IDs from s.
func (s *RowSchema) EncodeRowMap(dst []byte, row map[string]event.Value) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(row)))
	for k, v := range row {
		dst = binary.AppendUvarint(dst, uint64(s.Intern(k)))
		dst = AppendEventValue(dst, v)
	}
	return dst
}

// DecodeRowInto decodes one row encoded by EncodeBatchRow / EncodeRowMap into
// dst (clearing dst first).
func (s *RowSchema) DecodeRowInto(src []byte, dst map[string]event.Value) error {
	clear(dst)
	cnt, sz := binary.Uvarint(src)
	if sz <= 0 {
		return fmt.Errorf("pipeline: corrupt encoded row field count")
	}
	at := sz
	for range cnt {
		cid, csz := binary.Uvarint(src[at:])
		if csz <= 0 || int(cid) >= len(s.Names) {
			return fmt.Errorf("pipeline: corrupt encoded row column id %d", cid)
		}
		at += csz
		v, next, err := DecodeEventValue(src, at)
		if err != nil {
			return err
		}
		at = next
		dst[s.Names[cid]] = v
	}
	return nil
}

// AppendEventValue appends a compact binary encoding of v to dst.
func AppendEventValue(dst []byte, v event.Value) []byte {
	typ := v.Type()
	dst = append(dst, byte(typ))
	switch typ {
	case event.FieldTypeNull:
		return dst
	case event.FieldTypeString:
		s := v.AsString()
		dst = binary.AppendUvarint(dst, uint64(len(s)))
		return append(dst, s...)
	case event.FieldTypeInt:
		return binary.LittleEndian.AppendUint64(dst, uint64(v.AsInt()))
	case event.FieldTypeFloat:
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.AsFloat()))
	case event.FieldTypeBool:
		if v.AsBool() {
			return append(dst, 1)
		}
		return append(dst, 0)
	case event.FieldTypeTimestamp:
		return binary.LittleEndian.AppendUint64(dst, uint64(v.AsTimestamp().UnixNano()))
	case event.FieldTypeDuration:
		return binary.LittleEndian.AppendUint64(dst, uint64(v.AsDuration()))
	case event.FieldTypeArray:
		arr := v.AsArray()
		dst = binary.AppendUvarint(dst, uint64(len(arr)))
		for _, elem := range arr {
			dst = AppendEventValue(dst, elem)
		}
		return dst
	case event.FieldTypeObject:
		obj := v.AsObject()
		dst = binary.AppendUvarint(dst, uint64(len(obj)))
		for k, val := range obj {
			dst = binary.AppendUvarint(dst, uint64(len(k)))
			dst = append(dst, k...)
			dst = AppendEventValue(dst, val)
		}
		return dst
	default:
		return dst
	}
}

// DecodeEventValue decodes one event.Value written by AppendEventValue from
// src[at:] and returns the decoded value and next byte offset.
func DecodeEventValue(src []byte, at int) (event.Value, int, error) {
	if at >= len(src) {
		return event.Value{}, at, fmt.Errorf("pipeline: truncated value type")
	}
	typ := event.FieldType(src[at])
	at++
	switch typ {
	case event.FieldTypeNull:
		return event.NullValue(), at, nil
	case event.FieldTypeString:
		ln, sz := binary.Uvarint(src[at:])
		if sz <= 0 || at+sz+int(ln) > len(src) {
			return event.Value{}, at, fmt.Errorf("pipeline: truncated string value")
		}
		at += sz
		s := string(src[at : at+int(ln)])
		return event.StringValue(s), at + int(ln), nil
	case event.FieldTypeInt:
		if at+8 > len(src) {
			return event.Value{}, at, fmt.Errorf("pipeline: truncated int value")
		}
		return event.IntValue(int64(binary.LittleEndian.Uint64(src[at:]))), at + 8, nil
	case event.FieldTypeFloat:
		if at+8 > len(src) {
			return event.Value{}, at, fmt.Errorf("pipeline: truncated float value")
		}
		return event.FloatValue(math.Float64frombits(binary.LittleEndian.Uint64(src[at:]))), at + 8, nil
	case event.FieldTypeBool:
		if at >= len(src) {
			return event.Value{}, at, fmt.Errorf("pipeline: truncated bool value")
		}
		return event.BoolValue(src[at] != 0), at + 1, nil
	case event.FieldTypeTimestamp:
		if at+8 > len(src) {
			return event.Value{}, at, fmt.Errorf("pipeline: truncated timestamp value")
		}
		ns := int64(binary.LittleEndian.Uint64(src[at:]))
		return event.TimestampValue(time.Unix(0, ns).UTC()), at + 8, nil
	case event.FieldTypeDuration:
		if at+8 > len(src) {
			return event.Value{}, at, fmt.Errorf("pipeline: truncated duration value")
		}
		return event.DurationValue(time.Duration(int64(binary.LittleEndian.Uint64(src[at:])))), at + 8, nil
	case event.FieldTypeArray:
		cnt, sz := binary.Uvarint(src[at:])
		if sz <= 0 {
			return event.Value{}, at, fmt.Errorf("pipeline: corrupt array length")
		}
		at += sz
		arr := make([]event.Value, cnt)
		for i := range arr {
			v, next, err := DecodeEventValue(src, at)
			if err != nil {
				return event.Value{}, at, err
			}
			arr[i] = v
			at = next
		}
		return event.ArrayValue(arr), at, nil
	case event.FieldTypeObject:
		cnt, sz := binary.Uvarint(src[at:])
		if sz <= 0 {
			return event.Value{}, at, fmt.Errorf("pipeline: corrupt object length")
		}
		at += sz
		obj := make(map[string]event.Value, cnt)
		for range cnt {
			klen, ksz := binary.Uvarint(src[at:])
			if ksz <= 0 || at+ksz+int(klen) > len(src) {
				return event.Value{}, at, fmt.Errorf("pipeline: truncated object key")
			}
			at += ksz
			k := string(src[at : at+int(klen)])
			at += int(klen)
			v, next, err := DecodeEventValue(src, at)
			if err != nil {
				return event.Value{}, at, err
			}
			obj[k] = v
			at = next
		}
		return event.ObjectValue(obj), at, nil
	default:
		return event.NullValue(), at, nil
	}
}
