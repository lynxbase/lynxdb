package colstore

import (
	"bytes"
	"slices"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

const maxInternedSchemas = 4096

// partSchema holds immutable schema metadata copied from a local part's footer
// at open time so query compilation and schema inspection never remap evicted
// parts. Identical schemas are interned per PartPool so thousands of parts
// share a single allocation.
type partSchema struct {
	ordered     bool
	hasRest     bool
	paths       []string
	ids         map[string]uint32
	sortKey     []string
	footerKinds []uint8

	objectsOnce sync.Once
	objects     map[string][]uint32
}

func (s *partSchema) buildObjects() {
	s.objectsOnce.Do(func() {
		counts := map[string]int{}
		total := 0
		for _, full := range s.paths {
			for i := 0; i < len(full); i++ {
				if full[i] == '.' {
					counts[full[:i]]++
					total++
				}
			}
		}
		if total == 0 {
			return
		}
		ids := make([]uint32, total)
		s.objects = make(map[string][]uint32, len(counts))
		off := 0
		for prefix, n := range counts {
			s.objects[prefix] = ids[off : off : off+n]
			off += n
		}
		for id, full := range s.paths {
			for i := 0; i < len(full); i++ {
				if full[i] == '.' {
					prefix := full[:i]
					s.objects[prefix] = append(s.objects[prefix], uint32(id))
				}
			}
		}
	})
}

func (s *partSchema) objectPaths(path string) []uint32 {
	s.buildObjects()
	return s.objects[path]
}

func (s *partSchema) hasObject(path string) bool {
	return len(s.objectPaths(path)) > 0
}

func (s *partSchema) pathID(path string) (uint32, bool) {
	id, ok := s.ids[path]
	return id, ok
}

func (s *partSchema) cachedKinds(pathID uint32) (uint8, bool) {
	if s.footerKinds == nil || uint64(pathID) >= uint64(len(s.footerKinds)) {
		return 0, false
	}
	return s.footerKinds[pathID], true
}

func hashPartSchema(ordered, hasRest bool, paths, sortKey []string, kinds []uint8) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	if ordered {
		h = (h ^ 1) * prime64
	}
	if hasRest {
		h = (h ^ 2) * prime64
	}
	h = (h ^ uint64(len(paths))) * prime64
	for _, p := range paths {
		for i := 0; i < len(p); i++ {
			h = (h ^ uint64(p[i])) * prime64
		}
		h = (h ^ 0xff) * prime64
	}
	h = (h ^ uint64(len(sortKey))) * prime64
	for _, k := range sortKey {
		for i := 0; i < len(k); i++ {
			h = (h ^ uint64(k[i])) * prime64
		}
		h = (h ^ 0xfe) * prime64
	}
	if kinds != nil {
		h = (h ^ 0xfd) * prime64
		for _, k := range kinds {
			h = (h ^ uint64(k)) * prime64
		}
	}
	return h
}

func (s *partSchema) matches(ordered, hasRest bool, paths, sortKey []string, kinds []uint8) bool {
	if s.ordered != ordered || s.hasRest != hasRest {
		return false
	}
	if (s.footerKinds == nil) != (kinds == nil) {
		return false
	}
	if !bytes.Equal(s.footerKinds, kinds) {
		return false
	}
	if !slices.Equal(s.paths, paths) {
		return false
	}
	return slices.Equal(s.sortKey, sortKey)
}

func newPartSchema(ordered, hasRest bool, paths, sortKey []string, kinds []uint8) *partSchema {
	cpPaths := slices.Clone(paths)
	ids := make(map[string]uint32, len(cpPaths))
	for i, name := range cpPaths {
		ids[name] = uint32(i)
	}
	var cpSort []string
	if len(sortKey) > 0 {
		cpSort = slices.Clone(sortKey)
	}
	var cpKinds []uint8
	if kinds != nil {
		cpKinds = bytes.Clone(kinds)
	}
	return &partSchema{
		ordered:     ordered,
		hasRest:     hasRest,
		paths:       cpPaths,
		ids:         ids,
		sortKey:     cpSort,
		footerKinds: cpKinds,
	}
}

func (p *PartPool) internSchema(pt *part.Part) *partSchema {
	if pt == nil {
		return nil
	}
	ordered := pt.Ordered()
	hasRest := pt.HasRest()
	paths := pt.Paths()
	sortKey := pt.SortKey()
	kinds := pt.FooterKinds()
	if p == nil {
		return newPartSchema(ordered, hasRest, paths, sortKey, kinds)
	}
	h := hashPartSchema(ordered, hasRest, paths, sortKey, kinds)

	p.schemaMu.RLock()
	for _, cand := range p.schemaBuckets[h] {
		if cand.matches(ordered, hasRest, paths, sortKey, kinds) {
			p.schemaMu.RUnlock()
			return cand
		}
	}
	p.schemaMu.RUnlock()

	created := newPartSchema(ordered, hasRest, paths, sortKey, kinds)

	p.schemaMu.Lock()
	defer p.schemaMu.Unlock()
	if p.schemaBuckets == nil {
		p.schemaBuckets = make(map[uint64][]*partSchema, 16)
	}
	for _, cand := range p.schemaBuckets[h] {
		if cand.matches(ordered, hasRest, paths, sortKey, kinds) {
			return cand
		}
	}
	if p.schemaCount < maxInternedSchemas {
		p.schemaBuckets[h] = append(p.schemaBuckets[h], created)
		p.schemaCount++
	}
	return created
}
