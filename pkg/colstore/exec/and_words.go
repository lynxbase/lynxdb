package exec

import (
	"cmp"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func bitmapAllSet(bm vec.Bitmap, n int) bool {
	if n <= 0 {
		return true
	}
	full := n >> 6
	for i := range full {
		if bm[i] != ^uint64(0) {
			return false
		}
	}
	if rem := uint(n) & 63; rem != 0 {
		want := (uint64(1) << rem) - 1
		if bm[full]&want != want {
			return false
		}
	}

	return true
}

// guaranteedPresentOnPath reports whether any row matching p necessarily holds
// a present string value at path.
func guaranteedPresentOnPath(p *pred, path int) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predStr:
		return p.path == path && !(p.lowerFallback != nil && p.lowerAnyKind)
	case predAnd:
		for _, a := range p.args {
			if guaranteedPresentOnPath(a, path) {
				return true
			}
		}

		return false
	case predOr:
		if len(p.args) == 0 {
			return false
		}
		for _, a := range p.args {
			if !guaranteedPresentOnPath(a, path) {
				return false
			}
		}

		return true
	case predAtLeast:
		if len(p.args) == 0 || p.need <= 0 {
			return false
		}
		nonPresent := 0
		for _, a := range p.args {
			if !guaranteedPresentOnPath(a, path) {
				nonPresent++
			}
		}

		return p.need > nonPresent
	default:
		return false
	}
}

// hasUnsafeWithinNot reports whether p contains a field negation (within) on
// path that is not constrained by a sibling guaranteeing string presence.
// Used on sparse blocks (ref.Count < w.rows) where group 0 mixes absent rows
// with present rows holding no listed words.
func hasUnsafeWithinNot(p *pred, path int) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predNot:
		if p.within {
			return true
		}

		return hasUnsafeWithinNot(p.args[0], path)
	case predAnd:
		hasPos := false
		for _, a := range p.args {
			if guaranteedPresentOnPath(a, path) {
				hasPos = true

				break
			}
		}
		for _, a := range p.args {
			if a.kind == predNot && a.within && hasPos {
				if hasUnsafeWithinNot(a.args[0], path) {
					return true
				}

				continue
			}
			if hasUnsafeWithinNot(a, path) {
				return true
			}
		}

		return false
	case predOr, predAtLeast:
		for _, a := range p.args {
			if hasUnsafeWithinNot(a, path) {
				return true
			}
		}
	}

	return false
}

// groupWordTarget reports whether every open leaf of p in the open block is
// settled by a single flat factorized WordIndex (x.IsGrouped() && !x.Entries()).
func (w *worker) groupWordTarget(p *pred) (path int, ref *part.ColumnRef, x *part.WordIndex, leaves int, ok bool, err error) {
	if w.shared != nil || w.ext != nil || w.b == nil || w.blockHasRest || w.x.scanText || p == nil {
		return -1, nil, nil, 0, false, nil
	}
	path = -1
	ok, err = w.groupWordPath(p, &path, &leaves)
	if err != nil || !ok || path < 0 || leaves == 0 {
		return -1, nil, nil, 0, false, err
	}
	ref = w.ref(path, vec.KindString)
	if ref == nil {
		return -1, nil, nil, 0, false, nil
	}
	x, err = w.b.Words(ref)
	if err != nil || x == nil || !x.IsGrouped() || x.Entries() {
		return -1, nil, nil, 0, false, err
	}
	if ref.Count < w.rows && hasUnsafeWithinNot(p, path) {
		return -1, nil, nil, 0, false, nil
	}

	return path, ref, x, leaves, true, nil
}

func (w *worker) groupWordPath(p *pred, path, leaves *int) (bool, error) {
	if v := w.decide(p); v != some {
		return true, nil
	}
	switch p.kind {
	case predAnd, predOr, predAtLeast:
		for _, a := range p.args {
			ok, err := w.groupWordPath(a, path, leaves)
			if err != nil || !ok {
				return false, err
			}
		}

		return true, nil
	case predNot:
		if p.within {
			if *path >= 0 && *path != p.path {
				return false, nil
			}
			*path = p.path
		}

		return w.groupWordPath(p.args[0], path, leaves)
	case predStr:
		if !p.exact && !p.prefixed && !p.wordPat {
			return false, nil
		}
		if *path >= 0 && *path != p.path {
			return false, nil
		}
		listed, err := w.isListed(p)
		if err != nil || !listed {
			return false, err
		}
		*path = p.path
		*leaves++

		return true, nil
	default:
		return false, nil
	}
}

// evalGroupWords evaluates a boolean word subtree targeting a single flat
// factorized WordIndex purely in group-ID bitset space and expands group codes
// into a row selection at most once.
func (w *worker) evalGroupWords(p *pred, depth int) (verdict, bool, error) {
	_, _, x, leaves, ok, err := w.groupWordTarget(p)
	if err != nil || !ok || (leaves < 2 && p.kind != predNot) {
		return none, err != nil, err
	}
	nGroups := x.Groups()
	words := vec.BitmapWords(nGroups)
	dst := w.entryBitBuf(0, words)
	clear(dst)
	if err := w.evalGroupWordNode(p, x, nGroups, dst, 0); err != nil {
		return none, true, err
	}
	if bitmapEmpty(dst) {
		return none, true, nil
	}
	if bitmapAllSet(dst, nGroups) {
		return all, true, nil
	}
	if x.HasGroupCounts() {
		n, err := x.CountGroupBitmap(dst)
		if err != nil {
			return none, true, err
		}
		if n == 0 {
			return none, true, nil
		}
		if n == w.rows {
			return all, true, nil
		}
		if 32*n < w.rows {
			w.decoded = true
			s := &w.sels[depth]
			rows, err := x.AppendGroupBitmapRows(dst, s.list[:0])
			if err != nil {
				return none, true, err
			}
			s.kind, s.list = selList, rows

			return some, true, nil
		}
	}
	w.decoded = true
	rowBits := w.bits(depth)
	clear(rowBits)
	if err := x.OrGroupBitmapToRows(dst, rowBits); err != nil {
		return none, true, err
	}
	n := rowBits.Count()
	if n == 0 {
		return none, true, nil
	}
	if n == w.rows {
		return all, true, nil
	}

	return some, true, nil
}

// groupWordCount returns the exact matching row count of p in the open block
// when every open leaf targets a single flat factorized WordIndex. When the
// directory carries flagIndexGroupCounts, it sums per-group counts directly
// without loading or decompressing group codes.
func (w *worker) groupWordCount(p *pred) (int, bool, error) {
	_, _, x, leaves, ok, err := w.groupWordTarget(p)
	if err != nil || !ok || leaves == 0 {
		return 0, false, err
	}
	nGroups := x.Groups()
	dst := w.entryBitBuf(0, vec.BitmapWords(nGroups))
	clear(dst)
	if err := w.evalGroupWordNode(p, x, nGroups, dst, 0); err != nil {
		return 0, false, err
	}
	if bitmapEmpty(dst) {
		return 0, true, nil
	}
	if bitmapAllSet(dst, nGroups) {
		return w.rows, true, nil
	}
	n, err := x.CountGroupBitmap(dst)
	if err != nil {
		return 0, false, err
	}

	return n, true, nil
}

// evalGroupWordNode evaluates p into dst (assumed cleared on entry, sized for
// nGroups) purely in group-ID space without loading x.codes.
func (w *worker) evalGroupWordNode(p *pred, x *part.WordIndex, nGroups int, dst vec.Bitmap, edepth int) error {
	if err := w.x.check(); err != nil {
		return err
	}
	switch w.decide(p) {
	case none:
		return nil
	case all:
		dst.SetAll(nGroups)

		return nil
	}
	switch p.kind {
	case predStr:
		return w.orGroupWordLeaf(p, x, nGroups, dst)
	case predNot:
		if err := w.evalGroupWordNode(p.args[0], x, nGroups, dst, edepth); err != nil {
			return err
		}
		invertBitmap(dst, nGroups)

		return nil
	case predOr:
		return w.evalGroupWordOr(p.args, x, nGroups, dst, edepth)
	case predAnd:
		return w.evalGroupWordAnd(p.args, x, nGroups, dst, edepth)
	case predAtLeast:
		return w.evalGroupWordAtLeast(p, x, nGroups, dst, edepth)
	}

	return part.ErrCorrupt
}

func (w *worker) orGroupWordLeaf(p *pred, x *part.WordIndex, nGroups int, dst vec.Bitmap) error {
	switch {
	case p.exact:
		_, id, ok, err := w.listedWord(p)
		if err != nil {
			return err
		}
		if !ok || id < 0 {
			return nil
		}
		if x.Rows(id) == w.rows {
			dst.SetAll(nGroups)

			return nil
		}
		w.wordsByList++
		var one [1]int
		one[0] = id

		return x.OrWordsToGroups(one[:], dst)
	case p.prefixed:
		_, _, lo, hi, ok, err := w.listedPrefix(p)
		if err != nil {
			return err
		}
		if !ok || lo == hi {
			return nil
		}
		w.wordsByList++

		return x.OrRangeToGroups(lo, hi, dst)
	case p.wordPat:
		_, _, ids, ok, err := w.listedWordPat(p)
		if err != nil {
			return err
		}
		if !ok || len(ids) == 0 {
			return nil
		}
		w.wordsByList++

		return x.OrWordsToGroups(ids, dst)
	}

	return part.ErrCorrupt
}

func (w *worker) evalGroupWordOr(args []*pred, x *part.WordIndex, nGroups int, dst vec.Bitmap, edepth int) error {
	words := vec.BitmapWords(nGroups)
	var idBuf [16]int
	batchIDs := idBuf[:0]
	for _, a := range args {
		switch w.decide(a) {
		case none:
			continue
		case all:
			dst.SetAll(nGroups)

			return nil
		}
		if a.kind == predStr {
			switch {
			case a.exact:
				_, id, ok, err := w.listedWord(a)
				if err != nil {
					return err
				}
				if !ok || id < 0 {
					continue
				}
				if x.Rows(id) == w.rows {
					dst.SetAll(nGroups)

					return nil
				}
				w.wordsByList++
				batchIDs = append(batchIDs, id)

				continue
			case a.prefixed:
				_, _, lo, hi, ok, err := w.listedPrefix(a)
				if err != nil {
					return err
				}
				if !ok || lo == hi {
					continue
				}
				w.wordsByList++
				if err := x.OrRangeToGroups(lo, hi, dst); err != nil {
					return err
				}

				continue
			case a.wordPat:
				_, _, ids, ok, err := w.listedWordPat(a)
				if err != nil {
					return err
				}
				if !ok || len(ids) == 0 {
					continue
				}
				w.wordsByList++
				batchIDs = append(batchIDs, ids...)

				continue
			}
		}
		tmp := w.entryBitBuf(edepth+1, words)
		clear(tmp)
		if err := w.evalGroupWordNode(a, x, nGroups, tmp, edepth+1); err != nil {
			return err
		}
		for i, word := range tmp {
			dst[i] |= word
		}
	}
	if len(batchIDs) > 0 {
		return x.OrWordsToGroups(batchIDs, dst)
	}

	return nil
}

func (w *worker) groupWordEstRows(p *pred, x *part.WordIndex) int {
	if p.kind == predStr && p.exact {
		if _, id, ok, err := w.listedWord(p); err == nil && ok && id >= 0 {
			return x.Rows(id)
		}
	}

	return w.rows
}

func (w *worker) evalGroupWordAnd(args []*pred, x *part.WordIndex, nGroups int, dst vec.Bitmap, edepth int) error {
	type clause struct {
		p       *pred
		estRows int
	}
	var posBuf [16]clause
	var negBuf [8]clause
	pos := posBuf[:0]
	neg := negBuf[:0]
	for _, a := range args {
		switch w.decide(a) {
		case none:
			return nil
		case all:
			continue
		}
		if a.kind == predNot {
			neg = append(neg, clause{p: a.args[0], estRows: w.groupWordEstRows(a.args[0], x)})
		} else {
			pos = append(pos, clause{p: a, estRows: w.groupWordEstRows(a, x)})
		}
	}
	if len(pos) == 0 && len(neg) == 0 {
		dst.SetAll(nGroups)

		return nil
	}
	if len(pos) > 1 {
		slices.SortFunc(pos, func(a, b clause) int {
			return cmp.Compare(a.estRows, b.estRows)
		})
	}
	words := vec.BitmapWords(nGroups)
	if len(pos) > 0 {
		if err := w.evalGroupWordNode(pos[0].p, x, nGroups, dst, edepth); err != nil {
			return err
		}
		if bitmapEmpty(dst) {
			return nil
		}
		for _, cl := range pos[1:] {
			tmp := w.entryBitBuf(edepth+1, words)
			clear(tmp)
			if err := w.evalGroupWordNode(cl.p, x, nGroups, tmp, edepth+1); err != nil {
				return err
			}
			var anyBits uint64
			for i, word := range tmp {
				v := dst[i] & word
				dst[i] = v
				anyBits |= v
			}
			if anyBits == 0 {
				return nil
			}
		}
	} else {
		dst.SetAll(nGroups)
	}
	for _, cl := range neg {
		tmp := w.entryBitBuf(edepth+1, words)
		clear(tmp)
		if err := w.evalGroupWordNode(cl.p, x, nGroups, tmp, edepth+1); err != nil {
			return err
		}
		var anyBits uint64
		for i, word := range tmp {
			v := dst[i] &^ word
			dst[i] = v
			anyBits |= v
		}
		if anyBits == 0 {
			return nil
		}
	}

	return nil
}

func (w *worker) evalGroupWordAtLeast(p *pred, x *part.WordIndex, nGroups int, dst vec.Bitmap, edepth int) error {
	need := p.need
	var liveBuf [16]*pred
	live := liveBuf[:0]
	for _, a := range p.args {
		switch w.decide(a) {
		case all:
			need--
		case none:
			continue
		default:
			live = append(live, a)
		}
	}
	if need <= 0 {
		dst.SetAll(nGroups)

		return nil
	}
	if len(live) < need {
		return nil
	}
	if need == 1 {
		return w.evalGroupWordOr(live, x, nGroups, dst, edepth)
	}
	if need == len(live) {
		return w.evalGroupWordAnd(live, x, nGroups, dst, edepth)
	}
	words := vec.BitmapWords(nGroups)
	if need == 2 {
		seen1 := w.entryBitBuf(edepth+1, words)
		clear(seen1)
		tmp := w.entryBitBuf(edepth+2, words)
		for _, a := range live {
			clear(tmp)
			if err := w.evalGroupWordNode(a, x, nGroups, tmp, edepth+3); err != nil {
				return err
			}
			for i, word := range tmp {
				dst[i] |= seen1[i] & word
				seen1[i] |= word
			}
		}

		return nil
	}
	if need == 3 {
		seen1 := w.entryBitBuf(edepth+1, words)
		seen2 := w.entryBitBuf(edepth+2, words)
		clear(seen1)
		clear(seen2)
		tmp := w.entryBitBuf(edepth+3, words)
		for _, a := range live {
			clear(tmp)
			if err := w.evalGroupWordNode(a, x, nGroups, tmp, edepth+4); err != nil {
				return err
			}
			for i, word := range tmp {
				dst[i] |= seen2[i] & word
				seen2[i] |= seen1[i] & word
				seen1[i] |= word
			}
		}

		return nil
	}
	counts := w.entryCountBuf(edepth, nGroups)
	clear(counts)
	tmp := w.entryBitBuf(edepth+1, words)
	for _, a := range live {
		clear(tmp)
		if err := w.evalGroupWordNode(a, x, nGroups, tmp, edepth+2); err != nil {
			return err
		}
		for wi, word := range tmp {
			base := wi << 6
			for word != 0 {
				counts[base+bits.TrailingZeros64(word)]++
				word &= word - 1
			}
		}
	}
	needB := uint8(need)
	for i, c := range counts {
		if c >= needB {
			dst[i>>6] |= 1 << (uint(i) & 63)
		}
	}

	return nil
}

// andWords intersects listed row postings and returns a bit for each argument
// it consumed. Factorized grouped WordIndex clauses on the same column are
// evaluated purely in group-ID space before expanding group codes at most once.
// Dictionary entry IDs need translation through column codes and stay on the
// ordinary path.
func (w *worker) andWords(p *pred, depth int, have bool) (uint64, error) {
	if w.shared != nil || w.x.scanText || len(p.args) > 64 {
		return 0, nil
	}
	type groupedClause struct {
		argIdx int
		path   int
		x      *part.WordIndex
		p      *pred
		neg    bool
		rows   int
	}
	type flatTerm struct {
		argIdx int
		x      *part.WordIndex
		id     int
		neg    bool
		cost   int
	}
	var gBuf [16]groupedClause
	gClauses := gBuf[:0]
	var fBuf [8]flatTerm
	fTerms := fBuf[:0]
	hasPosPath := func(path int) bool {
		return slices.ContainsFunc(p.args, func(q *pred) bool {
			return guaranteedPresentOnPath(q, path)
		})
	}
	for i, a := range p.args {
		if w.decide(a) == all {
			continue
		}
		// Check whether argument a is a single-column subtree settled by a
		// flat factorized WordIndex (covers exact, prefix, wordPat, NOT, OR,
		// AT_LEAST on the same grouped column inside a mixed-column AND).
		if path, ref, x, leaves, ok, err := w.groupWordTargetForAndArg(a, hasPosPath); err != nil {
			return 0, err
		} else if ok && leaves > 0 && ref != nil {
			neg := a.kind == predNot
			var est int
			if neg {
				est = w.groupWordEstRows(a.args[0], x)
			} else {
				est = w.groupWordEstRows(a, x)
			}
			gClauses = append(gClauses, groupedClause{
				argIdx: i,
				path:   path,
				x:      x,
				p:      a,
				neg:    neg,
				rows:   est,
			})

			continue
		}
		neg, within := a.kind == predNot, a.within
		if neg {
			a = a.args[0]
		}
		// decide has already looked up each open word.
		if a.kind != predStr || !a.exact || w.wordAt[a.probe] <= 0 {
			continue
		}
		x, id, ok, err := w.listedWord(a)
		if err != nil {
			return 0, err
		}
		if !ok || x.Entries() || x.IsGrouped() || x.Rows(id) == w.rows {
			continue
		}
		// A field negation excludes missing and non-string values. It can
		// subtract the list alone if every surviving row has a string.
		if within && w.ref(a.path, vec.KindString).Count < w.rows && !slices.ContainsFunc(p.args, func(q *pred) bool {
			return q.kind == predStr && q.path == a.path && q.exact && !(q.lowerFallback != nil && q.lowerAnyKind)
		}) {
			continue
		}
		fTerms = append(fTerms, flatTerm{
			argIdx: i,
			x:      x,
			id:     id,
			neg:    neg,
			cost:   x.ListBytes(id, id+1) + 4*x.Rows(id),
		})
	}

	// Count grouped clauses per column so we combine every grouped column that
	// has >= 2 clauses (or >= 1 clause alongside other listed flat terms).
	type groupedCol struct {
		x     *part.WordIndex
		count int
		hasP  bool
	}
	var colsBuf [4]groupedCol
	gCols := colsBuf[:0]
	for i := range gClauses {
		gc := &gClauses[i]
		found := false
		for j := range gCols {
			if gCols[j].x == gc.x {
				gCols[j].count++
				if !gc.neg {
					gCols[j].hasP = true
				}
				found = true

				break
			}
		}
		if !found {
			gCols = append(gCols, groupedCol{x: gc.x, count: 1, hasP: !gc.neg})
		}
	}

	hasFlatLead := false
	for _, ft := range fTerms {
		if !ft.neg {
			hasFlatLead = true

			break
		}
	}
	activeGrouped := 0
	for _, c := range gCols {
		if c.count >= 2 || (c.count == 1 && (len(gCols) >= 2 || len(fTerms) > 0) && (c.hasP || hasFlatLead)) {
			activeGrouped += c.count
		}
	}
	if activeGrouped == 0 && (len(fTerms) < 2 || !hasFlatLead) {
		return 0, nil
	}

	acc := &w.sels[depth]
	var done uint64
	if activeGrouped > 0 {
		for _, col := range gCols {
			if col.count < 2 && !(len(gCols) >= 2 || len(fTerms) > 0) {
				continue
			}
			var colArgsBuf [16]*pred
			colArgs := colArgsBuf[:0]
			for i := range gClauses {
				if gClauses[i].x == col.x {
					done |= 1 << gClauses[i].argIdx
					colArgs = append(colArgs, gClauses[i].p)
				}
			}
			nGroups := col.x.Groups()
			groupMask := w.entryBitBuf(0, vec.BitmapWords(nGroups))
			clear(groupMask)
			if err := w.evalGroupWordAnd(colArgs, col.x, nGroups, groupMask, 0); err != nil {
				return 0, err
			}
			if bitmapEmpty(groupMask) {
				acc.kind, acc.list = selList, acc.list[:0]

				return done, nil
			}
			if bitmapAllSet(groupMask, nGroups) {
				continue
			}
			w.decoded = true
			target := depth + 1
			if !have {
				target = depth
			}
			dst := w.bits(target)
			clear(dst)
			if err := col.x.OrGroupBitmapToRows(groupMask, dst); err != nil {
				return 0, err
			}
			if target == depth {
				have = true
			} else {
				w.intersect(acc, &w.sels[depth+1])
			}
			if w.empty(acc) {
				return done, nil
			}
		}
	}

	if len(fTerms) > 0 && (len(fTerms) >= 2 || have) {
		lead, cost := -1, 0
		for i, t := range fTerms {
			if !t.neg && (lead < 0 || t.cost < cost) {
				lead, cost = i, t.cost
			}
		}
		if lead >= 0 || have {
			if lead > 0 {
				fTerms[0], fTerms[lead] = fTerms[lead], fTerms[0]
			}
			w.decoded = true
			for i, t := range fTerms {
				if err := w.x.check(); err != nil {
					return 0, err
				}
				done |= 1 << t.argIdx
				w.wordsByList++
				target := depth + 1
				if i == 0 && !have {
					// A uint32 per candidate takes less space than a bit per row
					// below this density. Keep that list sparse as it shrinks.
					if 32*t.x.Rows(t.id) < w.rows {
						rows, err := t.x.AppendList(t.id, acc.list[:0])
						if err != nil {
							return 0, err
						}
						acc.kind, acc.list = selList, rows
						have = true

						continue
					}
					target = depth
				}
				dst := w.bits(target)
				clear(dst)
				if err := t.x.OrWords([]int{t.id}, dst); err != nil {
					return 0, err
				}
				if target == depth {
					have = true

					continue
				}
				if !t.neg {
					w.intersect(acc, &w.sels[depth+1])
				} else if acc.kind == selList {
					n := 0
					for _, r := range acc.list {
						acc.list[n] = r
						n += 1 - int(dst[r>>6]>>(r&63)&1)
					}
					acc.list = acc.list[:n]
				} else {
					for j, word := range dst {
						acc.bits[j] &^= word
					}
				}
				if i+1 < len(fTerms) && w.empty(acc) {
					break
				}
			}
		}
	}

	if done != 0 && !have {
		// Every consumed grouped column matched all groups; populate acc so
		// evalAnd's have=true invariant holds.
		w.bits(depth).SetAll(w.rows)
	}

	return done, nil
}

// groupWordTargetForAndArg checks whether one argument of predAnd is settled
// by a single flat factorized WordIndex, allowing within-negation when a
// positive sibling on the same path exists in the parent AND.
func (w *worker) groupWordTargetForAndArg(a *pred, hasPosPath func(int) bool) (path int, ref *part.ColumnRef, x *part.WordIndex, leaves int, ok bool, err error) {
	if w.shared != nil || w.ext != nil || w.b == nil || w.blockHasRest || w.x.scanText || a == nil {
		return -1, nil, nil, 0, false, nil
	}
	path = -1
	ok, err = w.groupWordPath(a, &path, &leaves)
	if err != nil || !ok || path < 0 || leaves == 0 {
		return -1, nil, nil, 0, false, err
	}
	ref = w.ref(path, vec.KindString)
	if ref == nil {
		return -1, nil, nil, 0, false, nil
	}
	x, err = w.b.Words(ref)
	if err != nil || x == nil || !x.IsGrouped() || x.Entries() {
		return -1, nil, nil, 0, false, err
	}
	if ref.Count < w.rows {
		if a.kind == predNot && a.within {
			if !hasPosPath(path) || hasUnsafeWithinNot(a.args[0], path) {
				return -1, nil, nil, 0, false, nil
			}
		} else if hasUnsafeWithinNot(a, path) {
			return -1, nil, nil, 0, false, nil
		}
	}

	return path, ref, x, leaves, true, nil
}
