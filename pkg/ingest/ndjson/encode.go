// Package ndjson writes events as newline-delimited JSON objects, the form
// in which the database takes them.
package ndjson

import (
	"encoding/json"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/event"
)

// AppendEvent writes an event as one JSON object: its time, text and
// origin under _time, _raw, host, source and sourcetype, then its fields.
func AppendEvent(dst []byte, ev *event.Event) []byte {
	dst = append(dst, '{')
	n := 0
	key := func(k string) {
		if n > 0 {
			dst = append(dst, ',')
		}
		n++
		dst = appendString(dst, k)
		dst = append(dst, ':')
	}
	written := map[string]bool{}
	if !ev.Time.IsZero() {
		key("_time")
		dst = appendString(dst, ev.Time.UTC().Format(time.RFC3339Nano))
		written["_time"] = true
	}
	for _, f := range [...]struct{ k, v string }{{"_raw", ev.Raw}, {"host", ev.Host}, {"source", ev.Source}, {"sourcetype", ev.SourceType}} {
		if f.v != "" {
			key(f.k)
			dst = appendString(dst, f.v)
			written[f.k] = true
		}
	}
	for _, rawObj := range ev.RawJSONObjects {
		var objWritten []string
		dst, n, objWritten = appendRawJSONObjectMembers(dst, rawObj, n, written)
		for _, k := range objWritten {
			written[k] = true
		}
	}
	names := make([]string, 0, len(ev.Fields))
	for k, v := range ev.Fields {
		if !v.IsNull() && !written[k] {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	for _, k := range names {
		key(k)
		dst = appendValue(dst, ev.Fields[k])
	}

	return append(dst, '}')
}

// appendRawJSONObjectMembers streams top-level key:value members from a valid
// JSON object byte slice directly into dst, preserving exact number literals,
// duplicate keys within the same object, and nested structure while skipping
// keys already emitted by the event envelope or an earlier raw JSON object.
func appendRawJSONObjectMembers(dst, obj []byte, count int, skipKeys map[string]bool) ([]byte, int, []string) {
	pos := skipJSONSpace(obj, 0)
	if pos >= len(obj) || obj[pos] != '{' {
		return dst, count, nil
	}
	pos = skipJSONSpace(obj, pos+1)
	if pos < len(obj) && obj[pos] == '}' {
		return dst, count, nil
	}
	var added []string
	for pos < len(obj) {
		if obj[pos] != '"' {
			return dst, count, added
		}
		keyEnd, hasEscape := scanJSONString(obj, pos)
		if keyEnd < 0 {
			return dst, count, added
		}
		rawKey := obj[pos:keyEnd]
		var keyName string
		if !hasEscape {
			keyName = string(rawKey[1 : len(rawKey)-1])
		} else if err := json.Unmarshal(rawKey, &keyName); err != nil {
			return dst, count, added
		}
		pos = skipJSONSpace(obj, keyEnd)
		if pos >= len(obj) || obj[pos] != ':' {
			return dst, count, added
		}
		valStart := skipJSONSpace(obj, pos+1)
		valEnd := skipJSONValue(obj, valStart)
		if valEnd <= valStart {
			return dst, count, added
		}
		if !skipKeys[keyName] {
			if count > 0 {
				dst = append(dst, ',')
			}
			count++
			dst = append(dst, rawKey...)
			dst = append(dst, ':')
			dst = append(dst, obj[valStart:valEnd]...)
			added = append(added, keyName)
		}
		pos = skipJSONSpace(obj, valEnd)
		if pos >= len(obj) {
			return dst, count, added
		}
		if obj[pos] == ',' {
			pos = skipJSONSpace(obj, pos+1)
			continue
		}
		if obj[pos] == '}' {
			return dst, count, added
		}
		return dst, count, added
	}
	return dst, count, added
}

func skipJSONSpace(b []byte, pos int) int {
	for pos < len(b) {
		switch b[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}
	return pos
}

func scanJSONString(b []byte, pos int) (end int, hasEscape bool) {
	if pos >= len(b) || b[pos] != '"' {
		return -1, false
	}
	pos++
	for pos < len(b) {
		switch b[pos] {
		case '\\':
			hasEscape = true
			pos += 2
		case '"':
			return pos + 1, hasEscape
		default:
			pos++
		}
	}
	return -1, hasEscape
}

func skipJSONValue(b []byte, pos int) int {
	if pos >= len(b) {
		return -1
	}
	switch b[pos] {
	case '"':
		end, _ := scanJSONString(b, pos)
		return end
	case '{', '[':
		depth := 0
		for pos < len(b) {
			switch b[pos] {
			case '"':
				end, _ := scanJSONString(b, pos)
				if end < 0 {
					return -1
				}
				pos = end
			case '{', '[':
				depth++
				pos++
			case '}', ']':
				depth--
				pos++
				if depth == 0 {
					return pos
				}
			default:
				pos++
			}
		}
		return -1
	default:
		for pos < len(b) {
			switch b[pos] {
			case ',', '}', ']', ' ', '\t', '\r', '\n':
				return pos
			default:
				pos++
			}
		}
		return pos
	}
}

func appendValue(dst []byte, v event.Value) []byte {
	switch v.Type() {
	case event.FieldTypeString:
		return appendString(dst, v.AsString())
	case event.FieldTypeInt:
		return strconv.AppendInt(dst, v.AsInt(), 10)
	case event.FieldTypeFloat:
		b, err := json.Marshal(v.AsFloat())
		if err != nil {
			return append(dst, "null"...)
		}

		return append(dst, b...)
	case event.FieldTypeBool:
		return strconv.AppendBool(dst, v.AsBool())
	case event.FieldTypeTimestamp:
		return appendString(dst, v.AsTimestamp().UTC().Format(time.RFC3339Nano))
	}
	b, err := json.Marshal(v.Interface())
	if err != nil {
		return appendString(dst, v.String())
	}

	return append(dst, b...)
}

const hexDigits = "0123456789abcdef"

// appendString writes s as a JSON string.
func appendString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' && c < utf8.RuneSelf {
			i++

			continue
		}
		if c < utf8.RuneSelf {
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
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
			}
			i++
			start = i

			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `�`...)
			i += size
			start = i

			continue
		}
		i += size
	}

	return append(append(dst, s[start:]...), '"')
}
