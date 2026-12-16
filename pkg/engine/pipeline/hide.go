package pipeline

import (
	"context"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

// HideIterator owns freshly decoded scan batches. Remove members before
// any expression, wildcard or whole-row operator can inspect their values.
type HideIterator struct {
	Iterator
	Fields ir.HiddenFields
	path   []byte
}

func (h *HideIterator) Next(ctx context.Context) (*Batch, error) {
	b, err := h.Iterator.Next(ctx)
	if err != nil || b == nil {
		return nil, err
	}
	for name, values := range b.Columns {
		if h.Fields.Hides(name) {
			delete(b.Columns, name)
			delete(b.Present, name)
			continue
		}
		rest := name == shred.RestPath
		if !rest && !h.Fields.Partial(name) {
			continue
		}
		h.path = append(h.path[:0], name...)
		for i, v := range values {
			h.strip(v, rest)
			if rest && v.Type() == event.FieldTypeObject && len(v.AsObject()) == 0 {
				if b.Present == nil {
					b.Present = map[string][]bool{}
				}
				if b.Present[name] == nil {
					b.Present[name] = densePresence(b.Len)
				}
				b.Present[name][i] = false
				values[i] = event.Value{}
			}
		}
	}
	return b, nil
}

// Array elements share the path of their container. Overflow keys in
// _rest are already absolute paths.
func (h *HideIterator) strip(v event.Value, rest bool) {
	switch v.Type() {
	case event.FieldTypeObject:
		obj := v.AsObject()
		n := len(h.path)
		for key, child := range obj {
			if n > 0 {
				h.path = append(h.path, '.')
			}
			h.path = append(h.path, key...)
			if h.Fields.Hides(string(h.path)) || rest && h.Fields.Hides(string(h.path[len(shred.RestPath)+1:])) {
				delete(obj, key)
			} else {
				h.strip(child, rest)
			}
			h.path = h.path[:n]
		}
	case event.FieldTypeArray:
		for _, child := range v.AsArray() {
			h.strip(child, rest)
		}
	}
}
