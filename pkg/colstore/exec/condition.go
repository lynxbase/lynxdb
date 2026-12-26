package exec

import (
	"encoding/binary"
	"maps"
	"math"
	"slices"
)

// condition returns bytes that two filters share only when they pass the
// same rows, or false for a filter with a function, which has no name.
func condition(dst []byte, e *Expr) ([]byte, bool) {
	if e.Op == opBM25 || e.Op == OpFunc || e.Op == OpInSet || e.Op == OpLookup {
		return dst, false
	}
	dst = append(dst, byte(e.Op), byte(e.Kind), byte(e.Value.Kind), 0)
	if e.Value.Bool {
		dst[len(dst)-1] = 1
	}
	if e.Not {
		dst[len(dst)-1] |= 2
	}
	dst = binary.LittleEndian.AppendUint64(dst, uint64(e.Value.Int))
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(e.Value.Float))
	dst = binary.AppendUvarint(dst, uint64(len(e.Path)))
	dst = binary.AppendUvarint(append(dst, e.Path...), uint64(len(e.Value.Bytes)))
	dst = e.Pattern.AppendKey(append(dst, e.Value.Bytes...))
	switch e.Op {
	case OpIn:
		// A list longer than a name may be has none, as a function does.
		size := 0
		for v := range e.Set {
			size += len(v)
		}
		if size > maxCondition {
			return dst, false
		}
		dst = binary.AppendUvarint(dst, uint64(len(e.Set)))
		for _, v := range slices.Sorted(maps.Keys(e.Set)) {
			dst = append(binary.AppendUvarint(dst, uint64(len(v))), v...)
		}
	case OpInNum:
		var ok bool
		if dst, ok = e.Nums.appendKey(dst); !ok {
			return dst, false
		}
	case OpExtract:
		if e.Regex == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(e.EmptyOnMiss)), byte(btoi(e.IRText)))
		dst = binary.AppendVarint(dst, int64(e.Group))
		dst = append(binary.AppendUvarint(dst, uint64(len(e.Regex.Pattern))), e.Regex.Pattern...)
	case OpRegexpReplace:
		if e.Replace == nil {
			return dst, false
		}
		dst = append(dst, byte(btoi(e.Replace.FirstOnly)))
		dst = append(binary.AppendUvarint(dst, uint64(len(e.Replace.Pattern))), e.Replace.Pattern...)
		tmpl := e.Replace.Template
		if tmpl == "" && e.Replace.Replacer != nil {
			tmpl = e.Replace.Replacer.Template()
		}
		dst = append(binary.AppendUvarint(dst, uint64(len(tmpl))), tmpl...)
	case OpJSONExtract:
		if e.JSON == nil {
			return dst, false
		}
		dst = append(binary.AppendUvarint(dst, uint64(len(e.JSON.Key))), e.JSON.Key...)
	}
	dst = binary.AppendUvarint(dst, uint64(len(e.Args)))
	for _, a := range e.Args {
		var ok bool
		if dst, ok = condition(dst, a); !ok {
			return dst, false
		}
	}

	return dst, true
}

// maxCondition is the longest name a filter gets: a longer one costs more to
// look up than it saves.
const maxCondition = 4096
