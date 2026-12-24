package exec

import (
	"slices"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type restExecState struct {
	mu       sync.Mutex
	resolved map[string]struct{}
}

// restCacheEntry holds the lazily projected columns for one plan path in the
// currently open block when that block carries a _rest overflow column.
type restCacheEntry struct {
	blockGen uint64
	hasRest  bool
	present  uint8
	cols     [kindSlots + 1]vec.Column
	builder  builder
	merged   builder
}

func (e *restCacheEntry) held() int {
	n := e.builder.held() + e.merged.held()
	for k := vec.KindNull; k <= vec.KindVariant; k++ {
		n += e.cols[k].Retained()
	}

	return n
}

// restColumn returns the column of kind at path for a block that carries _rest.
// When no row in _rest holds path, it returns the native column directly with
// zero copying. When at least one row in _rest holds path, it overlays _rest
// values onto any rows where native columns have no value and marks path in
// w.restHit so the query emits a _rest overflow warning.
func (w *worker) restColumn(path int, kind vec.Kind) (*vec.Column, error) {
	if err := w.ensureRestProjected(path); err != nil {
		return nil, err
	}
	e := &w.restCache[path]
	if !e.hasRest {
		return w.nativeColumn(path, kind)
	}
	if e.present&kindBit(kind) == 0 {
		return nil, nil
	}

	return &e.cols[kind], nil
}

func (w *worker) ensureRestProjected(path int) error {
	if len(w.restCache) <= path {
		next := make([]restCacheEntry, len(w.q.paths))
		copy(next, w.restCache)
		w.restCache = next
	}
	e := &w.restCache[path]
	if e.blockGen == w.blockGen {
		return nil
	}
	e.blockGen = w.blockGen
	e.hasRest = false
	e.present = 0

	restCol, err := w.nativeColumn(w.q.restPath, vec.KindVariant)
	if err != nil {
		return err
	}
	if restCol == nil || restCol.Rows == 0 {
		return nil
	}

	targetPath := w.q.paths[path]
	sc := &w.jsonScratch
	rows := w.rows
	hits := 0
	for r := 0; r < rows; r++ {
		if r&1023 == 0 {
			if err := w.x.check(); err != nil {
				return err
			}
		}
		if !restCol.IsValid(r) {
			continue
		}
		v, ok := sc.scanVariantRestPath(restCol.Bytes(r), targetPath, nil, true)
		if !ok {
			continue
		}
		if hits == 0 {
			e.builder.begin(rows)
		}
		putJSONResult(&e.builder, r, v, true)
		hits++
	}
	if hits == 0 {
		return nil
	}

	// Mark this path as resolved from _rest overflow for query warnings.
	if w.restHit == nil {
		hits := make([]bool, len(w.q.paths))
		w.restHit = &hits
	} else if len(*w.restHit) <= path {
		next := make([]bool, len(w.q.paths))
		copy(next, *w.restHit)
		*w.restHit = next
	}
	(*w.restHit)[path] = true

	// Check whether any native column also holds values for path in this block
	// (possible after compaction merges a wide block with a narrow block).
	hasNative := false
	for k := vec.KindNull; k <= vec.KindVariant; k++ {
		if w.ref(path, k) != nil {
			hasNative = true
			break
		}
	}
	if !hasNative {
		op, err := e.builder.finish()
		if err != nil {
			return err
		}
		for k := vec.KindNull; k <= vec.KindVariant; k++ {
			if c := op.cols[k]; c != nil {
				e.cols[k] = *c
				e.present |= kindBit(k)
			}
		}
		e.hasRest = true

		return nil
	}

	// Merged-block overlay: native column values win over _rest values for rows
	// that already hold a native value.
	restOp, err := e.builder.finish()
	if err != nil {
		return err
	}
	var nativeOp operand
	for k := vec.KindNull; k <= vec.KindVariant; k++ {
		if w.ref(path, k) != nil {
			c, err := w.nativeColumn(path, k)
			if err != nil {
				return err
			}
			nativeOp.cols[k] = c
		}
	}
	e.merged.begin(rows)
	for r := 0; r < rows; r++ {
		if r&1023 == 0 {
			if err := w.x.check(); err != nil {
				return err
			}
		}
		if nv := nativeOp.at(r); nv.Kind != KindAny {
			putJSONResult(&e.merged, r, nv, true)
		} else if rv := restOp.at(r); rv.Kind != KindAny {
			putJSONResult(&e.merged, r, rv, true)
		}
	}
	outOp, err := e.merged.finish()
	if err != nil {
		return err
	}
	for k := vec.KindNull; k <= vec.KindVariant; k++ {
		if c := outOp.cols[k]; c != nil {
			e.cols[k] = *c
			e.present |= kindBit(k)
		}
	}
	e.hasRest = true

	return nil
}

// restFilterRulesOut probes the open block's _rest token/ngram filter when
// path has no native string column in this block, pruning blocks that cannot
// contain the required literal tokens without decompressing _rest.
func (w *worker) restFilterRulesOut(p *pred) bool {
	if w.x.scanText || w.shared != nil || w.q.restPath < 0 || !w.pathOK[w.q.restPath] {
		return false
	}
	if w.has(p.path, vec.KindString) {
		return false
	}
	restID := w.pathID[w.q.restPath]
	switch p.kind {
	case predStrEq:
		if p.lit.Kind == vec.KindString && len(p.tokens) > 0 {
			may, err := w.b.MayContainProbeIn(restID, vec.KindVariant, part.FilterProbe{Hashes: p.tokens})
			if err != nil {
				w.fault = err

				return false
			}

			return !may
		}
	case predStr:
		if p.op == OpMatch && (len(p.tokens) > 0 || len(p.prefixes) > 0 || len(p.ngrams) > 0) {
			may, err := w.b.MayContainProbeIn(restID, vec.KindVariant, part.FilterProbe{
				Hashes:   p.tokens,
				Prefixes: p.prefixes,
				Ngrams:   p.ngrams,
				Chars:    p.chars,
			})
			if err != nil {
				w.fault = err

				return false
			}

			return !may
		}
	}

	return false
}

func (x *execution) markRestResolved(path string) {
	if x.restState == nil {
		return
	}
	x.restState.mu.Lock()
	if x.restState.resolved == nil {
		x.restState.resolved = make(map[string]struct{}, 4)
	}
	x.restState.resolved[path] = struct{}{}
	x.restState.mu.Unlock()
}

func (x *execution) collectRestResolved(active []*worker) []string {
	var seen map[string]struct{}
	for _, w := range active {
		if w.restHit == nil {
			continue
		}
		for i, hit := range *w.restHit {
			if !hit || i >= len(x.q.paths) {
				continue
			}
			if seen == nil {
				seen = make(map[string]struct{}, 4)
			}
			seen[x.q.paths[i]] = struct{}{}
		}
	}
	if x.restState != nil {
		x.restState.mu.Lock()
		for p := range x.restState.resolved {
			if seen == nil {
				seen = make(map[string]struct{}, len(x.restState.resolved))
			}
			seen[p] = struct{}{}
		}
		x.restState.mu.Unlock()
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	slices.Sort(out)

	return out
}
