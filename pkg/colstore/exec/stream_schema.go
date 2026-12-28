package exec

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// StreamSchema maps output names to unions of physical kinds (one bit per
// vec.Kind). Zero denotes an expression whose type needs batch inference.
type StreamSchema map[string]uint8

// Use the exact snapshot prepared for Each, without opening any blocks or
// fetching directories from older parts lacking kind metadata.
func (q *query) streamSchema(snap *colstore.Snapshot) StreamSchema {
	out := make(StreamSchema, len(q.names))
	kinds := func(h *colstore.Handle, id uint32) uint8 {
		if mask, ok := h.MetaCachedKinds(id); ok {
			return mask
		}
		return 1 << vec.KindVariant
	}
	if q.rest {
		fields := fieldNames{q: q}
		for _, h := range snap.Parts() {
			for id, path := range h.MetaPaths() {
				if !fields.skip(path) {
					out[path] |= kinds(h, uint32(id))
				}
			}
		}
	}
	for i, name := range q.names {
		if name == placeName || slices.Contains(q.hide, name) {
			continue
		}
		var mask uint8
		if e := q.rowExprs[i]; e.op == OpColumn {
			path := q.paths[e.path]
			for _, h := range snap.Parts() {
				if id, ok := h.MetaPathID(path); ok {
					mask |= kinds(h, id)
				}
			}
		}
		out[name] = mask
	}
	return out
}
