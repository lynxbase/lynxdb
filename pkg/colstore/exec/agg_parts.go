package exec

import (
	"math"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// countedParts are the parts that an aggregate counted without their blocks.
type countedParts struct {
	parts         map[*part.Part]struct{}
	blocks        int64
	skippedByTime int64
	allDone       bool
}

func (c *countedParts) skip(p *part.Part, _ int) bool {
	_, ok := c.parts[p]

	return ok
}

// countParts answers a count of rows by one stored column from the parts
// that count its values, and returns them for the scan to leave out.
func (x *execution) countParts(snap *colstore.Snapshot) *countedParts {
	q := x.q
	ap := q.agg
	if ap == nil || !ap.rowsOnly || len(ap.keys) != 1 || !q.timed || x.shared != nil {
		return nil
	}
	e := ap.keys[0]
	var lt *LookupTable
	lookupCol := 0
	keyCol := e
	if e.op == OpLookup && len(e.args) == 1 && e.lookup != nil && !e.lookup.matchNull && ap.chart == nil {
		lt = e.lookup
		lookupCol = int(e.lookupCol)
		keyCol = e.args[0]
	}
	if keyCol.op != OpColumn || (keyCol.kind != KindAny && keyCol.kind != vec.KindString) {
		return nil
	}
	var c *countedParts
	var a *aggWorker
	for _, h := range snap.Parts() {
		if x.check() != nil {
			return nil
		}
		if h.Rows == 0 || h.MinTime < q.minT || h.MaxTime > q.maxT {
			continue
		}
		if h.HasRest() {
			continue
		}
		var counts *part.Counts
		if id, ok := h.PathID(q.paths[keyCol.path]); ok {
			if counts, ok = h.Counts(id); !ok {
				continue
			}
		}
		if c == nil {
			c = &countedParts{parts: map[*part.Part]struct{}{}}
			w := x.workers[0]
			if w == nil {
				w = newWorker(x)
				x.workers[0] = w
			}
			a = &w.agg
		}
		c.parts[h.Part] = struct{}{}
		c.blocks += int64(h.NumBlocks())
		a.w.blocks += int64(h.NumBlocks())
		a.w.matched += int64(h.Rows)
		// The rows that a counted path does not hold have the null key.
		missing := h.Rows
		if counts != nil {
			missing -= counts.Held
			for i, v := range counts.Values {
				if i&1023 == 0 && x.check() != nil {
					return nil
				}
				if lt != nil {
					outVal := lt.LookupString(lookupCol, v)
					if outVal.IsNull() {
						missing += counts.Rows[i]

						continue
					}
					a.s.key = appendSingleKey(a.s.key[:0], outVal)
					a.addRows(a.s.key, counts.Rows[i])

					continue
				}
				a.s.key = appendKeyBytes(a.s.key[:0], tagString, v, true)
				a.addRows(a.s.key, counts.Rows[i])
			}
		}
		if missing != 0 && (ap.chart == nil || ap.chart.UseNull) {
			a.s.key = append(a.s.key[:0], tagNull)
			a.addRows(a.s.key, missing)
		}
	}

	return c
}

func appendSingleKey(dst []byte, v Value) []byte {
	switch v.Kind {
	case vec.KindBool:
		return appendKeyBool(dst, v.Bool)
	case vec.KindInt:
		return appendKeyInt(dst, v.Int)
	case vec.KindFloat:
		return appendKeyFloat(dst, v.Float)
	case vec.KindString, vec.KindVariant:
		return appendKeyBytes(dst, bytesTag(v.Kind), v.Bytes, true)
	}

	return append(dst, tagNull)
}

// addRows adds rows to the group of key.
func (a *aggWorker) addRows(key []byte, rows uint64) {
	g := a.group(key, keyHash(key))
	if a.plan.rows >= 0 {
		a.words[g*a.stride+a.plan.rows] += int64(rows)
	}
}

// countPartWords answers ungrouped COUNT(*) queries whose filter (after
// stripping whole-part-satisfied time bounds) reduces to a single word,
// prefix, or single-token pattern (optionally negated) directly from each
// part's SEC_PART_WORD_COUNTS without opening blocks.
func (x *execution) countPartWords(snap *colstore.Snapshot) (*countedParts, error) {
	q := x.q
	ap := q.agg
	if ap == nil || !ap.rowsOnly || len(ap.keys) != 0 || x.shared != nil || x.scanText || snap.HasKeyFilter() {
		return nil, nil
	}
	lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
	filter := q.filter
	if q.cut != nil {
		lo, hi = q.cut.lo, q.cut.hi
		filter = q.cut.untimed
	}
	if filter == nil {
		return nil, nil
	}
	var leaf *pred
	negated, within := false, false
	switch filter.kind {
	case predStr:
		leaf = filter
	case predNot:
		if len(filter.args) == 1 && filter.args[0].kind == predStr {
			leaf = filter.args[0]
			negated = true
			within = filter.within
			if within && filter.path != leaf.path {
				return nil, nil
			}
		}
	}
	if leaf == nil || (!leaf.exact && !leaf.prefixed && !leaf.wordPat) {
		return nil, nil
	}

	pathName := q.paths[leaf.path]
	var c *countedParts
	var a *aggWorker
	allDone := true
	var skippedByTime int64

	for _, h := range snap.Parts() {
		if err := x.check(); err != nil {
			return nil, err
		}
		if h.Rows == 0 {
			continue
		}
		if lo > hi || h.MaxTime < lo || h.MinTime > hi {
			skippedByTime += int64(h.NumBlocks())

			continue
		}
		if h.MinTime < lo || h.MaxTime > hi {
			allDone = false

			continue
		}
		if h.HasRest() {
			allDone = false

			continue
		}

		var rows uint64
		pathID, hasPath := h.PathID(pathName)
		if !hasPath {
			// Only bypass tiny parts when they carry SEC_PART_WORD_COUNTS so
			// small single-part tests observe block-level skip stats as before.
			if !h.HasPartWordCounts() {
				allDone = false

				continue
			}
			if negated && !within {
				rows = h.Rows
			}
		} else {
			if h.NoWords(pathID) || !h.HasPartWordCounts() {
				allDone = false

				continue
			}
			if leaf.lowerFallback != nil && leaf.lowerAnyKind {
				kinds, known := h.CachedKinds(pathID)
				if !known || kinds&kindBit(vec.KindVariant) != 0 {
					allDone = false

					continue
				}
			}
			pwc, err := h.PartWordCounts(pathID)
			if err != nil {
				return nil, err
			}
			if pwc == nil {
				allDone = false

				continue
			}
			if leaf.lowerFallback != nil && !leaf.lowerASCIISafe && !pwc.AllASCII() {
				allDone = false

				continue
			}
			var matched uint64
			var settled bool
			switch {
			case leaf.exact:
				matched, settled = pwc.Find(leaf.word)
			case leaf.prefixed:
				matched, settled = pwc.SettlePrefix(leaf.prefix, leaf.prefixIK)
			case leaf.wordPat:
				matched, settled = pwc.SettlePattern(&leaf.pat, leaf.wordPatIK)
			}
			if !settled {
				allDone = false

				continue
			}
			if negated {
				base := h.Rows
				if within {
					base = pwc.ColRows()
				}
				if matched > base {
					return nil, part.ErrCorrupt
				}
				rows = base - matched
			} else {
				rows = matched
			}
		}

		if c == nil {
			c = &countedParts{parts: make(map[*part.Part]struct{}, len(snap.Parts()))}
			w := x.workers[0]
			if w == nil {
				w = newWorker(x)
				x.workers[0] = w
			}
			a = &w.agg
		}
		c.parts[h.Part] = struct{}{}
		c.blocks += int64(h.NumBlocks())
		a.w.byDirectory += int64(h.NumBlocks())
		if rows > 0 {
			a.words[a.plan.rows] += int64(rows)
			a.w.blocks += int64(h.NumBlocks())
			a.w.matched += int64(rows)
		}
	}

	if c != nil {
		c.allDone = allDone
		c.skippedByTime = skippedByTime
	}

	return c, nil
}
