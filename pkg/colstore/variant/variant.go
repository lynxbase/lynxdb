// Package variant is a compact binary encoding for JSON values that have no
// column of their own, such as arrays; a value starts with a tag byte and
// containers carry their byte length, so a reader can skip one without
// decoding it.
package variant

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	tagNull   = 0x00
	tagFalse  = 0x01
	tagTrue   = 0x02
	tagInt    = 0x03 // zigzag uvarint
	tagFloat  = 0x04 // 8 bytes little-endian
	tagString = 0x05 // uvarint length, bytes
	tagArray  = 0x06 // uint32 byte length, elements
	tagObject = 0x07 // uint32 byte length, then (uvarint key length, key, value) pairs
	tagNumber = 0x08 // uvarint length, decimal digits of an integer outside int64
)

// ErrCorrupt reports an encoding that cannot be decoded.
var ErrCorrupt = errors.New("variant: corrupt value")

// AppendNull appends a null.
func AppendNull(dst []byte) []byte { return append(dst, tagNull) }

// AppendBool appends a boolean.
func AppendBool(dst []byte, v bool) []byte {
	if v {
		return append(dst, tagTrue)
	}

	return append(dst, tagFalse)
}

// AppendInt appends an integer.
func AppendInt(dst []byte, v int64) []byte {
	dst = append(dst, tagInt)

	return binary.AppendUvarint(dst, uint64(v<<1)^uint64(v>>63))
}

// AppendFloat appends a float.
func AppendFloat(dst []byte, v float64) []byte {
	dst = append(dst, tagFloat)

	return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v))
}

// AppendString appends a string.
func AppendString(dst, s []byte) []byte {
	dst = append(dst, tagString)
	dst = binary.AppendUvarint(dst, uint64(len(s)))

	return append(dst, s...)
}

// AppendStr appends a string without converting it to a byte slice.
func AppendStr(dst []byte, s string) []byte {
	dst = append(dst, tagString)
	dst = binary.AppendUvarint(dst, uint64(len(s)))

	return append(dst, s...)
}

// AppendNumber appends an integer too large for int64 as its decimal digits,
// with an optional leading minus sign.
func AppendNumber(dst, digits []byte) []byte {
	dst = append(dst, tagNumber)
	dst = binary.AppendUvarint(dst, uint64(len(digits)))

	return append(dst, digits...)
}

func isIntegerText(s []byte) bool {
	if len(s) > 0 && s[0] == '-' {
		s = s[1:]
	}
	if len(s) == 0 || (s[0] == '0' && len(s) > 1) {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}

	return true
}

// BeginArray opens an array and returns the mark to pass to End.
func BeginArray(dst []byte) ([]byte, int) {
	dst = append(dst, tagArray, 0, 0, 0, 0)

	return dst, len(dst)
}

// BeginObject opens an object and returns the mark to pass to End.
func BeginObject(dst []byte) ([]byte, int) {
	dst = append(dst, tagObject, 0, 0, 0, 0)

	return dst, len(dst)
}

// AppendKey appends an object key; the member value must follow.
func AppendKey(dst, key []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(key)))

	return append(dst, key...)
}

// AppendKeyStr appends an object key without converting it to a byte slice.
func AppendKeyStr(dst []byte, key string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(key)))

	return append(dst, key...)
}

// End closes the container opened at mark.
func End(dst []byte, mark int) []byte {
	binary.LittleEndian.PutUint32(dst[mark-4:], uint32(len(dst)-mark))

	return dst
}

// AppendJSON appends the JSON text of the value at the start of v.
func AppendJSON(dst, v []byte) ([]byte, error) {
	dst, _, err := appendJSON(dst, v, 0)

	return dst, err
}

const maxDepth = 512

func appendJSON(dst, v []byte, depth int) (out, rest []byte, err error) {
	if len(v) == 0 || depth > maxDepth {
		return dst, nil, ErrCorrupt
	}
	tag, v := v[0], v[1:]
	switch tag {
	case tagNull:
		return append(dst, "null"...), v, nil
	case tagFalse:
		return append(dst, "false"...), v, nil
	case tagTrue:
		return append(dst, "true"...), v, nil
	case tagInt:
		u, n := binary.Uvarint(v)
		if n <= 0 {
			return dst, nil, ErrCorrupt
		}

		return strconv.AppendInt(dst, int64(u>>1)^-int64(u&1), 10), v[n:], nil
	case tagFloat:
		if len(v) < 8 {
			return dst, nil, ErrCorrupt
		}

		return AppendJSONFloat(dst, math.Float64frombits(binary.LittleEndian.Uint64(v))), v[8:], nil
	case tagString:
		u, n := binary.Uvarint(v)
		if n <= 0 || u > uint64(len(v)-n) {
			return dst, nil, ErrCorrupt
		}
		end := n + int(u)

		return AppendJSONString(dst, v[n:end]), v[end:], nil
	case tagNumber:
		u, n := binary.Uvarint(v)
		if n <= 0 || u > uint64(len(v)-n) || !isIntegerText(v[n:n+int(u)]) {
			return dst, nil, ErrCorrupt
		}
		end := n + int(u)

		return append(dst, v[n:end]...), v[end:], nil
	case tagArray, tagObject:
		if len(v) < 4 {
			return dst, nil, ErrCorrupt
		}
		size := int(binary.LittleEndian.Uint32(v))
		if size > len(v)-4 {
			return dst, nil, ErrCorrupt
		}
		body, rest := v[4:4+size], v[4+size:]
		if tag == tagArray {
			dst = append(dst, '[')
			for i := 0; len(body) > 0; i++ {
				if i > 0 {
					dst = append(dst, ',')
				}
				if dst, body, err = appendJSON(dst, body, depth+1); err != nil {
					return dst, nil, err
				}
			}

			return append(dst, ']'), rest, nil
		}
		dst = append(dst, '{')
		for i := 0; len(body) > 0; i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			u, n := binary.Uvarint(body)
			if n <= 0 || u > uint64(len(body)-n) {
				return dst, nil, ErrCorrupt
			}
			dst = AppendJSONString(dst, body[n:n+int(u)])
			dst = append(dst, ':')
			if dst, body, err = appendJSON(dst, body[n+int(u):], depth+1); err != nil {
				return dst, nil, err
			}
		}

		return append(dst, '}'), rest, nil
	}

	return dst, nil, ErrCorrupt
}

// AppendJSONFloat appends f as a JSON number, or null when JSON has no
// representation for it.
func AppendJSONFloat(dst []byte, f float64) []byte {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return append(dst, "null"...)
	}
	abs := math.Abs(f)
	format := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}

	return strconv.AppendFloat(dst, f, format, -1, 64)
}

const hex = "0123456789abcdef"

// jsonSafe marks ASCII bytes (0x20..0x7F excluding '"' and '\\') that require
// no JSON string escaping.
var jsonSafe = [256]bool{
	0x20: true, 0x21: true, 0x23: true, 0x24: true, 0x25: true, 0x26: true, 0x27: true,
	0x28: true, 0x29: true, 0x2a: true, 0x2b: true, 0x2c: true, 0x2d: true, 0x2e: true, 0x2f: true,
	0x30: true, 0x31: true, 0x32: true, 0x33: true, 0x34: true, 0x35: true, 0x36: true, 0x37: true,
	0x38: true, 0x39: true, 0x3a: true, 0x3b: true, 0x3c: true, 0x3d: true, 0x3e: true, 0x3f: true,
	0x40: true, 0x41: true, 0x42: true, 0x43: true, 0x44: true, 0x45: true, 0x46: true, 0x47: true,
	0x48: true, 0x49: true, 0x4a: true, 0x4b: true, 0x4c: true, 0x4d: true, 0x4e: true, 0x4f: true,
	0x50: true, 0x51: true, 0x52: true, 0x53: true, 0x54: true, 0x55: true, 0x56: true, 0x57: true,
	0x58: true, 0x59: true, 0x5a: true, 0x5b: true, 0x5d: true, 0x5e: true, 0x5f: true,
	0x60: true, 0x61: true, 0x62: true, 0x63: true, 0x64: true, 0x65: true, 0x66: true, 0x67: true,
	0x68: true, 0x69: true, 0x6a: true, 0x6b: true, 0x6c: true, 0x6d: true, 0x6e: true, 0x6f: true,
	0x70: true, 0x71: true, 0x72: true, 0x73: true, 0x74: true, 0x75: true, 0x76: true, 0x77: true,
	0x78: true, 0x79: true, 0x7a: true, 0x7b: true, 0x7c: true, 0x7d: true, 0x7e: true, 0x7f: true,
}

// AppendJSONString appends s as a quoted JSON string.
// Safe ASCII strings scan 8 bytes per step using branchless SWAR and copy into
// dst with a single capacity check.
func AppendJSONString(dst, s []byte) []byte {
	const (
		lo8    = 0x0101010101010101
		hi8    = 0x8080808080808080
		ctrl8  = 0x2020202020202020
		quote8 = 0x2222222222222222
		slash8 = 0x5c5c5c5c5c5c5c5c
	)
	rem := s
	for len(rem) >= 8 {
		w := binary.LittleEndian.Uint64(rem)
		q := w ^ quote8
		bs := w ^ slash8
		if ((w | (w - ctrl8) | ((q - lo8) &^ q) | ((bs - lo8) &^ bs)) & hi8) != 0 {
			break
		}
		rem = rem[8:]
	}
	for j, c := range rem {
		if !jsonSafe[c] {
			return appendJSONStringSlow(dst, s, len(s)-len(rem)+j)
		}
	}
	n := len(dst)
	need := n + len(s) + 2
	if cap(dst) < need {
		dst = slices.Grow(dst, len(s)+2)
	}
	dst = dst[:need]
	dst[n] = '"'
	copy(dst[n+1:], s)
	dst[need-1] = '"'

	return dst
}

func appendJSONStringSlow(dst, s []byte, i int) []byte {
	dst = append(dst, '"')
	start := 0
	for i < len(s) {
		c := s[i]
		if jsonSafe[c] {
			i++

			continue
		}
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRune(s[i:])
			if r != utf8.RuneError || size != 1 {
				i += size

				continue
			}
			dst = append(dst, s[start:i]...)
			dst = append(dst, `�`...)
			i++
			start = i

			continue
		}
		dst = append(dst, s[start:i]...)
		switch c {
		case '"', '\\':
			dst = append(dst, '\\', c)
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xF])
		}
		i++
		start = i
	}
	dst = append(dst, s[start:]...)

	return append(dst, '"')
}

// ForEachString calls fn with every string inside the value at the start of
// v, including object keys' values but not the keys themselves.
func ForEachString(v []byte, fn func(s []byte)) {
	forEachString(v, fn, 0)
}

func forEachString(v []byte, fn func(s []byte), depth int) []byte {
	if len(v) == 0 || depth > maxDepth {
		return nil
	}
	tag, v := v[0], v[1:]
	switch tag {
	case tagNull, tagFalse, tagTrue:
		return v
	case tagInt:
		_, n := binary.Uvarint(v)
		if n <= 0 {
			return nil
		}

		return v[n:]
	case tagFloat:
		if len(v) < 8 {
			return nil
		}

		return v[8:]
	case tagString:
		u, n := binary.Uvarint(v)
		if n <= 0 || u > uint64(len(v)-n) {
			return nil
		}
		fn(v[n : n+int(u)])

		return v[n+int(u):]
	case tagNumber:
		u, n := binary.Uvarint(v)
		if n <= 0 || u > uint64(len(v)-n) {
			return nil
		}

		return v[n+int(u):]
	case tagArray, tagObject:
		if len(v) < 4 {
			return nil
		}
		size := int(binary.LittleEndian.Uint32(v))
		if size > len(v)-4 {
			return nil
		}
		body, rest := v[4:4+size], v[4+size:]
		for len(body) > 0 {
			if tag == tagObject {
				u, n := binary.Uvarint(body)
				if n <= 0 || u > uint64(len(body)-n) {
					return rest
				}
				body = body[n+int(u):]
			}
			body = forEachString(body, fn, depth+1)
		}

		return rest
	}

	return nil
}

// KindOfTag maps a binary variant value tag byte to its columnar vec.Kind.
func KindOfTag(tag byte) vec.Kind {
	switch tag {
	case tagNull:
		return vec.KindNull
	case tagFalse, tagTrue:
		return vec.KindBool
	case tagInt:
		return vec.KindInt
	case tagFloat:
		return vec.KindFloat
	case tagString:
		return vec.KindString
	default:
		return vec.KindVariant
	}
}

// ForEachObjectKey calls fn for every member key of a top-level variant object
// v, flattening nested variant objects with '.' separators (matching shred's
// dotted path convention). Iteration stops early if fn returns false.
func ForEachObjectKey(v []byte, fn func(path []byte, tag byte) bool) {
	if len(v) < 5 || v[0] != tagObject {
		return
	}
	var prefixBuf [256]byte
	forEachObjectKey(v, prefixBuf[:0], fn, 0)
}

func forEachObjectKey(v []byte, prefix []byte, fn func(path []byte, tag byte) bool, depth int) bool {
	if len(v) < 5 || v[0] != tagObject || depth > maxDepth {
		return true
	}
	size := int(binary.LittleEndian.Uint32(v[1:5]))
	if size > len(v)-5 {
		return true
	}
	body := v[5 : 5+size]
	for len(body) > 0 {
		u, n := binary.Uvarint(body)
		if n <= 0 || u > uint64(len(body)-n) {
			return true
		}
		key := body[n : n+int(u)]
		valStart := body[n+int(u):]
		if len(valStart) == 0 {
			return true
		}
		tag := valStart[0]
		next := skipValue(valStart)
		if next == nil {
			return true
		}
		valSlice := valStart[:len(valStart)-len(next)]
		var full []byte
		if len(prefix) == 0 {
			full = key
		} else {
			full = append(prefix, '.')
			full = append(full, key...)
		}
		if tag == tagObject {
			// Empty object is a leaf variant; non-empty nested object recurses.
			if len(valSlice) >= 5 && binary.LittleEndian.Uint32(valSlice[1:5]) > 0 {
				if !forEachObjectKey(valSlice, full, fn, depth+1) {
					return false
				}
			} else if !fn(full, tag) {
				return false
			}
		} else if !fn(full, tag) {
			return false
		}
		body = next
	}

	return true
}

func skipValue(v []byte) []byte {
	if len(v) == 0 {
		return nil
	}
	tag, rest := v[0], v[1:]
	switch tag {
	case tagNull, tagFalse, tagTrue:
		return rest
	case tagInt:
		_, n := binary.Uvarint(rest)
		if n <= 0 {
			return nil
		}

		return rest[n:]
	case tagFloat:
		if len(rest) < 8 {
			return nil
		}

		return rest[8:]
	case tagString, tagNumber:
		u, n := binary.Uvarint(rest)
		if n <= 0 || u > uint64(len(rest)-n) {
			return nil
		}

		return rest[n+int(u):]
	case tagArray, tagObject:
		if len(rest) < 4 {
			return nil
		}
		size := int(binary.LittleEndian.Uint32(rest))
		if size > len(rest)-4 {
			return nil
		}

		return rest[4+size:]
	}

	return nil
}

// ArrayBody reports whether v starts with a variant array and returns its
// concatenated element bytes without allocating.
func ArrayBody(v []byte) ([]byte, bool) {
	if len(v) < 5 || v[0] != tagArray {
		return nil, false
	}
	size := int(binary.LittleEndian.Uint32(v[1:5]))
	if size > len(v)-5 {
		return nil, false
	}
	return v[5 : 5+size], true
}

// ObjectBody reports whether v starts with a variant object and returns its
// concatenated (key, value) member bytes without allocating.
func ObjectBody(v []byte) ([]byte, bool) {
	if len(v) < 5 || v[0] != tagObject {
		return nil, false
	}
	size := int(binary.LittleEndian.Uint32(v[1:5]))
	if size > len(v)-5 {
		return nil, false
	}
	return v[5 : 5+size], true
}

// DecodeKey decodes the next object member key from an ObjectBody slice
// without allocating, returning the key bytes and the remaining slice starting
// at the member value.
func DecodeKey(body []byte) (key, rest []byte, ok bool) {
	u, n := binary.Uvarint(body)
	if n <= 0 || u > uint64(len(body)-n) {
		return nil, nil, false
	}
	end := n + int(u)
	return body[n:end], body[end:], true
}

// ElemKind classifies a decoded scalar variant element.
type ElemKind uint8

const (
	ElemInvalid ElemKind = iota
	ElemNull
	ElemBool
	ElemInt
	ElemFloat
	ElemString
	ElemComplex // nested array, object, or big integer
)

// DecodeNext decodes the next element from a variant array body without
// allocating, returning its kind, scalar payload, and remaining bytes.
func DecodeNext(body []byte) (kind ElemKind, boolVal bool, intVal int64, floatVal float64, strVal []byte, rest []byte) {
	if len(body) == 0 {
		return ElemInvalid, false, 0, 0, nil, nil
	}
	tag, v := body[0], body[1:]
	switch tag {
	case tagNull:
		return ElemNull, false, 0, 0, nil, v
	case tagFalse:
		return ElemBool, false, 0, 0, nil, v
	case tagTrue:
		return ElemBool, true, 0, 0, nil, v
	case tagInt:
		u, n := binary.Uvarint(v)
		if n <= 0 {
			return ElemInvalid, false, 0, 0, nil, nil
		}
		return ElemInt, false, int64(u>>1) ^ -int64(u&1), 0, nil, v[n:]
	case tagFloat:
		if len(v) < 8 {
			return ElemInvalid, false, 0, 0, nil, nil
		}
		return ElemFloat, false, 0, math.Float64frombits(binary.LittleEndian.Uint64(v)), nil, v[8:]
	case tagString:
		u, n := binary.Uvarint(v)
		if n <= 0 || u > uint64(len(v)-n) {
			return ElemInvalid, false, 0, 0, nil, nil
		}
		end := n + int(u)
		return ElemString, false, 0, 0, v[n:end], v[end:]
	case tagNumber:
		u, n := binary.Uvarint(v)
		if n <= 0 || u > uint64(len(v)-n) {
			return ElemInvalid, false, 0, 0, nil, nil
		}
		end := n + int(u)
		return ElemComplex, false, 0, 0, v[n:end], v[end:]
	case tagArray, tagObject:
		if len(v) < 4 {
			return ElemInvalid, false, 0, 0, nil, nil
		}
		size := int(binary.LittleEndian.Uint32(v))
		if size > len(v)-4 {
			return ElemInvalid, false, 0, 0, nil, nil
		}
		return ElemComplex, false, 0, 0, body[:5+size], v[4+size:]
	default:
		return ElemInvalid, false, 0, 0, nil, nil
	}
}
