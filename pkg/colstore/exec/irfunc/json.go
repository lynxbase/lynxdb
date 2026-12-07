package irfunc

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// encodeJSON writes x as JSON text without escaping HTML, as the row engine
// does; NaN and infinities have no JSON form and give false.
func encodeJSON(dst []byte, x any) ([]byte, bool) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(x); err != nil {
		return dst, false
	}

	return append(dst, bytes.TrimRight(buf.Bytes(), "\n")...), true
}

func (c *ctx) encodeJSON(x any) val {
	start := len(c.out)
	var ok bool
	if c.out, ok = encodeJSON(c.out, x); !ok {
		return null
	}

	return c.result(start)
}

// jsonArg converts a value to embed in JSON text.
func jsonArg(v val) any {
	switch v.k {
	case kNull:
		return nil
	case kInt:
		return v.n
	case kFloat:
		return v.f
	case kBool:
		return v.n != 0
	}

	return interfaceForm(leaf(v))
}

type pathStep struct {
	key   string
	index int
	all   bool
	isKey bool
}

// parsePath parses a JSONPath or Splunk/spath path into pathStep slices.
func parsePath(p string) ([]pathStep, bool) {
	parsed, ok := exec.ParseJSONPath(p)
	if !ok {
		return nil, false
	}
	if len(parsed.Steps) == 0 {
		return nil, true
	}
	steps := make([]pathStep, len(parsed.Steps))
	for i, st := range parsed.Steps {
		steps[i] = pathStep{key: st.Key, index: st.Index, all: st.All, isKey: st.IsKey}
	}

	return steps, true
}

// mutatePath applies f to the parent container of the path's last step,
// creating intermediate objects when create is set.
func mutatePath(root any, steps []pathStep, create bool, f func(parent any, last pathStep) any) any {
	if len(steps) == 0 {
		return root
	}
	if len(steps) == 1 {
		return f(root, steps[0])
	}
	s := steps[0]
	switch t := root.(type) {
	case map[string]any:
		if !s.isKey {
			return root
		}
		child, ok := t[s.key]
		if !ok {
			if !create {
				return root
			}
			child = map[string]any{}
		}
		t[s.key] = mutatePath(child, steps[1:], create, f)
	case []any:
		if s.isKey {
			return root
		}
		for i := range t {
			if s.all || i == s.index || (s.index < 0 && i == len(t)+s.index) {
				t[i] = mutatePath(t[i], steps[1:], create, f)
			}
		}
	}

	return root
}

func jsonEditor(edit func(parent any, last pathStep, value any) any, takesValue bool) impl {
	return func(c *ctx, a []val) val {
		if a[0].k == kNull {
			return null
		}
		root, ok := decodeJSON(a[0])
		if !ok {
			return null
		}
		stride := 1
		if takesValue {
			stride = 2
		}
		for i := 1; i+stride-1 < len(a); i += stride {
			p, ok := c.str(a[i])
			if !ok {
				return null
			}
			steps, ok := parsePath(p)
			if !ok {
				return null
			}
			var value any
			if takesValue {
				value = jsonArg(a[i+1])
			}
			root = mutatePath(root, steps, takesValue, func(parent any, last pathStep) any { return edit(parent, last, value) })
		}
		return c.encodeJSON(root)
	}
}

func init() {
	fixed("json", func(c *ctx, a []val) val {
		if _, ok := decodeJSON(a[0]); ok && a[0].k == kStr {
			return a[0]
		}
		if a[0].k == kArray || a[0].k == kObject {
			s, _ := c.str(a[0])
			return strVal(s)
		}
		return null
	})
	fixed("json_valid", func(_ *ctx, a []val) val {
		if a[0].k != kStr {
			return boolVal(false)
		}
		_, ok := decodeJSON(a[0])
		return boolVal(ok)
	})
	fixed("json_object", func(c *ctx, a []val) val {
		if len(a)%2 != 0 {
			return null
		}
		out := map[string]any{}
		for i := 0; i < len(a); i += 2 {
			k, ok := c.str(a[i])
			if !ok {
				return null
			}
			out[strings.Clone(k)] = jsonArg(a[i+1])
		}
		return c.encodeJSON(out)
	})
	fixed("json_array", func(c *ctx, a []val) val {
		out := make([]any, len(a))
		for i, v := range a {
			out[i] = jsonArg(v)
		}
		return c.encodeJSON(out)
	})
	fixed("json_array_length", strict(func(_ *ctx, a []val) val {
		x, ok := decodeJSON(a[0])
		arr, isArr := x.([]any)
		if !ok || !isArr {
			return null
		}
		return intVal(int64(len(arr)))
	}))
	fixed("json_keys", strict(func(c *ctx, a []val) val {
		x, ok := decodeJSON(a[0])
		obj, isObj := x.(map[string]any)
		if !ok || !isObj {
			return null
		}
		keys := make([]string, 0, len(obj))
		for k := range obj {
			keys = append(keys, k)
		}
		sortStrings(keys)
		out := make([]any, len(keys))
		for i, k := range keys {
			out[i] = k
		}
		return c.encodeJSON(out)
	}))
	def("json_extract", func(*ir.Call) (func() impl, error) {
		return func() impl { return jsonExtract() }, nil
	})
	fixed("json_delete", jsonEditor(func(parent any, last pathStep, _ any) any {
		switch t := parent.(type) {
		case map[string]any:
			if last.isKey {
				delete(t, last.key)
			}
		case []any:
			if !last.isKey && !last.all {
				i := last.index
				if i < 0 {
					i += len(t)
				}
				if i >= 0 && i < len(t) {
					return append(append([]any(nil), t[:i]...), t[i+1:]...)
				}
			}
		}
		return parent
	}, false))
	fixed("json_set", jsonEditor(func(parent any, last pathStep, v any) any {
		switch t := parent.(type) {
		case map[string]any:
			if last.isKey {
				t[last.key] = v
			}
		case []any:
			i := last.index
			if i < 0 {
				i += len(t)
			}
			if !last.isKey && i >= 0 && i < len(t) {
				t[i] = v
			}
		}
		return parent
	}, true))
	appendTo := func(extend bool) impl {
		return jsonEditor(func(parent any, last pathStep, v any) any {
			m, ok := parent.(map[string]any)
			if !ok || !last.isKey {
				return parent
			}
			arr, ok := m[last.key].([]any)
			if !ok {
				return parent
			}
			if extend {
				items, isArr := v.([]any)
				if !isArr {
					if s, isStr := v.(string); isStr {
						if x, ok := decodeJSON(strVal(s)); ok {
							items, isArr = x.([]any)
						}
					}
				}
				if isArr {
					m[last.key] = append(arr, items...)
					return parent
				}
			}
			m[last.key] = append(arr, v)
			return parent
		}, true)
	}
	fixed("json_append", appendTo(false))
	fixed("json_extend", appendTo(true))
}

func jsonExtract() impl {
	var ev exec.JSONEvaluator
	var pathArgs []string
	return strict(func(c *ctx, a []val) val {
		var src exec.Value
		switch a[0].k {
		case kStr:
			src = exec.Value{Kind: vec.KindString, Bytes: stringBytes(a[0].s)}
		case kArray, kObject:
			src = exec.Value{Kind: vec.KindVariant, Bytes: stringBytes(a[0].s)}
		default:
			return null
		}
		pathArgs = pathArgs[:0]
		for _, pv := range a[1:] {
			p, _ := c.str(pv)
			pathArgs = append(pathArgs, p)
		}
		var v exec.Value
		v, c.out = ev.EvalDynamic(src, pathArgs, c.out)

		return in(v, argPlain)
	})
}

// sortStrings sorts by insertion, as the row engine does; the order is the
// same as any other sort's.
func sortStrings(xs []string) {
	for i := 1; i < len(xs); i++ {
		for j := i; j > 0 && xs[j-1] > xs[j]; j-- {
			xs[j-1], xs[j] = xs[j], xs[j-1]
		}
	}
}
