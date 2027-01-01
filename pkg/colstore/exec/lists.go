package exec

import (
	"bytes"
	"cmp"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A block's large text columns list the rows of their frequent words (see
// part.WordIndex). A whole word that a column lists, or a prefix settled by a
// complete directory or its unlisted-word summary, is answered from its lists,
// which reads no text, and a count of a single word's rows from the directory,
// which reads no list.

// maxUnionLists is the word-range size up to which prefix searches always
// union WordIndex lists before falling back on a list-vs-text cost check.
const maxUnionLists = 64

func prefixUseLists(x *part.WordIndex, ref *part.ColumnRef, lo, hi int) bool {
	if hi-lo <= maxUnionLists {
		return true
	}
	textBytes := ref.DataSize()

	return textBytes > 0 && x.ListBytes(lo, hi)*4 < textBytes
}

// listedPrefix returns the WordIndex and matching word range [lo, hi) for p
// when the open block's directory can settle p's prefix without reading text.
// Results are cached per probe for the open block.
func (w *worker) listedPrefix(p *pred) (*part.WordIndex, *part.ColumnRef, int, int, bool, error) {
	if !p.prefixed || p.kind != predStr || w.shared != nil || w.x.scanText {
		return nil, nil, 0, 0, false, nil
	}
	e := &w.prefixAt[p.probe]
	if e.state == prefixFallback {
		return nil, nil, 0, 0, false, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		e.state = prefixFallback

		return nil, nil, 0, 0, false, nil
	}
	x, err := w.b.Words(ref)
	if err != nil || x == nil {
		e.state = prefixFallback

		return nil, nil, 0, 0, false, err
	}
	switch e.state {
	case prefixEmpty:
		return x, ref, 0, 0, true, nil
	case prefixRange:
		return x, ref, int(e.lo), int(e.hi), true, nil
	}
	if !x.CanSettlePrefix(p.prefix) {
		e.state = prefixFallback

		return nil, nil, 0, 0, false, nil
	}
	lo, hi := x.FindPrefix(p.prefix)
	if lo == hi {
		e.state = prefixEmpty
		w.wordsByList++

		return x, ref, 0, 0, true, nil
	}
	if (p.prefixIK && x.HasNonASCIIWord(lo, hi)) || !prefixUseLists(x, ref, lo, hi) {
		e.state = prefixFallback

		return nil, nil, 0, 0, false, nil
	}
	e.state, e.lo, e.hi = prefixRange, int32(lo), int32(hi)

	return x, ref, lo, hi, true, nil
}

const (
	wordMiss   int32 = -1
	wordAbsent int32 = -2
)

// listedWord returns the index of the words of the column that p, a match
// of one column, searches in the open block, and the number of p's word in
// it, when p is a whole word that the index settles: i >= 0 when the word is
// listed, or i == -1 when a complete directory or unlisted-word summary proves
// the word is absent from the column. It looks a word up once a block.
func (w *worker) listedWord(p *pred) (*part.WordIndex, int, bool, error) {
	if !p.exact || p.kind != predStr || w.shared != nil || w.x.scanText {
		return nil, 0, false, nil
	}
	at := w.wordAt[p.probe]
	if at == wordMiss {
		return nil, 0, false, nil
	}
	if at == wordAbsent {
		return nil, -1, true, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		w.wordAt[p.probe] = wordMiss

		return nil, 0, false, nil
	}
	x, err := w.b.Words(ref)
	if err != nil || x == nil {
		w.wordAt[p.probe] = wordMiss

		return nil, 0, false, err
	}
	if at > 0 {
		return x, int(at - 1), true, nil
	}
	i, ok := x.Find(p.word)
	if !ok {
		if x.CanSettlePrefix(p.word) {
			w.wordAt[p.probe] = wordAbsent

			return x, -1, true, nil
		}
		w.wordAt[p.probe] = wordMiss

		return nil, 0, false, nil
	}
	w.wordAt[p.probe] = int32(i + 1)

	return x, i, true, nil
}

func patUseLists(x *part.WordIndex, ref *part.ColumnRef, ids []int) bool {
	if len(ids) <= maxUnionLists {
		return true
	}
	textBytes := ref.DataSize()

	return textBytes > 0 && x.ListBytesIDs(ids)*4 < textBytes
}

// listedWordPat returns the WordIndex and matching word IDs for p when the
// open block's directory can settle p's single-token pattern without reading
// text. Results are cached per probe for the open block.
func (w *worker) listedWordPat(p *pred) (*part.WordIndex, *part.ColumnRef, []int, bool, error) {
	if !p.wordPat || p.kind != predStr || w.shared != nil || w.x.scanText {
		return nil, nil, nil, false, nil
	}
	e := &w.patAt[p.probe]
	if e.state == patFallback {
		return nil, nil, nil, false, nil
	}
	if p.lowerFallback != nil && (!p.lowerASCIISafe || (p.lowerAnyKind && w.ref(p.path, vec.KindVariant) != nil)) {
		e.state = patFallback

		return nil, nil, nil, false, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		e.state = patFallback

		return nil, nil, nil, false, nil
	}
	x, err := w.b.Words(ref)
	if err != nil || x == nil {
		e.state = patFallback

		return nil, nil, nil, false, err
	}
	switch e.state {
	case patEmpty:
		return x, ref, nil, true, nil
	case patMatched:
		return x, ref, w.patIDs[e.from:e.to], true, nil
	}
	if !x.CanSettlePattern(&p.pat) {
		e.state = patFallback

		return nil, nil, nil, false, nil
	}
	from := len(w.patIDs)
	ids, sawNonASCII := x.AppendMatchingWordsChecked(w.patIDs, &p.pat)
	w.patIDs = ids
	matched := ids[from:]
	if p.wordPatIK && sawNonASCII {
		w.patIDs = w.patIDs[:from]
		e.state = patFallback

		return nil, nil, nil, false, nil
	}
	if len(matched) == 0 {
		e.state = patEmpty
		w.wordsByList++

		return x, ref, nil, true, nil
	}
	if !patUseLists(x, ref, matched) {
		w.patIDs = w.patIDs[:from]
		e.state = patFallback

		return nil, nil, nil, false, nil
	}
	e.state, e.from, e.to = patMatched, int32(from), int32(len(w.patIDs))

	return x, ref, matched, true, nil
}

// isListed reports whether the open block's WordIndex settles p.
func (w *worker) isListed(p *pred) (bool, error) {
	if p.prefixed {
		_, _, _, _, ok, err := w.listedPrefix(p)

		return ok, err
	}
	if p.wordPat {
		_, _, _, ok, err := w.listedWordPat(p)

		return ok, err
	}
	_, _, ok, err := w.listedWord(p)

	return ok, err
}

// listedDecide settles p from its column's WordIndex directory alone: all for
// a matching word held by every row, none for a settled pattern or prefix with
// no matching listed word, and some otherwise. Any error goes to w.fault.
func (w *worker) listedDecide(p *pred) verdict {
	if p.exact {
		x, i, ok, err := w.listedWord(p)
		if err != nil {
			w.fault = err
		}
		if ok {
			if i < 0 {
				return none
			}
			if x.Rows(i) == w.rows {
				return all
			}
		}

		return some
	}
	if p.prefixed {
		x, _, lo, hi, ok, err := w.listedPrefix(p)
		if err != nil {
			w.fault = err
		}
		if !ok {
			return some
		}
		if lo == hi {
			return none
		}
		for i := lo; i < hi; i++ {
			if x.Rows(i) == w.rows {
				return all
			}
		}

		return some
	}
	if p.wordPat {
		x, _, ids, ok, err := w.listedWordPat(p)
		if err != nil {
			w.fault = err
		}
		if !ok {
			return some
		}
		if len(ids) == 0 {
			return none
		}
		for _, id := range ids {
			if x.Rows(id) == w.rows {
				return all
			}
		}
	}

	return some
}

// evalListed selects the rows that hold p, a whole word, settled prefix, or
// settled single-token pattern that the open block's WordIndex answers, from
// its lists; it reports false for another node.
func (w *worker) evalListed(p *pred, depth int) (verdict, bool, error) {
	if p.prefixed {
		x, _, lo, hi, ok, err := w.listedPrefix(p)
		if !ok || err != nil {
			return none, false, err
		}
		if lo == hi {
			return none, true, nil
		}
		w.wordsByList++
		w.decoded = true
		for i := lo; i < hi; i++ {
			if x.Rows(i) == w.rows {
				return all, true, nil
			}
		}
		if !x.Entries() {
			if hi-lo == 1 {
				s := &w.sels[depth]
				if s.list, err = x.AppendList(lo, s.list[:0]); err != nil {
					return none, true, err
				}
				if len(s.list) == 0 {
					return none, true, nil
				}
				if len(s.list) == w.rows {
					return all, true, nil
				}
				s.kind = selList

				return some, true, nil
			}
			dst := w.bits(depth)
			clear(dst)
			if err = x.OrRange(lo, hi, dst); err != nil {
				return none, true, err
			}
			n := dst.Count()
			if n == 0 {
				return none, true, nil
			}
			if n == w.rows {
				return all, true, nil
			}

			return some, true, nil
		}
		c, err := w.entryCodes(p.path)
		if err != nil {
			return none, true, err
		}
		if w.idx, err = x.AppendRange(lo, hi, w.idx[:0]); err != nil {
			return none, true, err
		}

		return w.entryRows(c, x.Universe(), w.idx, depth), true, nil
	}
	if p.wordPat {
		x, _, ids, ok, err := w.listedWordPat(p)
		if !ok || err != nil {
			return none, false, err
		}
		if len(ids) == 0 {
			return none, true, nil
		}
		w.wordsByList++
		w.decoded = true
		for _, id := range ids {
			if x.Rows(id) == w.rows {
				return all, true, nil
			}
		}
		if !x.Entries() {
			if len(ids) == 1 {
				s := &w.sels[depth]
				if s.list, err = x.AppendList(ids[0], s.list[:0]); err != nil {
					return none, true, err
				}
				if len(s.list) == 0 {
					return none, true, nil
				}
				if len(s.list) == w.rows {
					return all, true, nil
				}
				s.kind = selList

				return some, true, nil
			}
			dst := w.bits(depth)
			clear(dst)
			if err = x.OrWords(ids, dst); err != nil {
				return none, true, err
			}
			n := dst.Count()
			if n == 0 {
				return none, true, nil
			}
			if n == w.rows {
				return all, true, nil
			}

			return some, true, nil
		}
		c, err := w.entryCodes(p.path)
		if err != nil {
			return none, true, err
		}
		if w.idx, err = x.AppendWords(ids, w.idx[:0]); err != nil {
			return none, true, err
		}

		return w.entryRows(c, x.Universe(), w.idx, depth), true, nil
	}
	x, i, ok, err := w.listedWord(p)
	if !ok || err != nil {
		return none, false, err
	}
	w.wordsByList++
	if i < 0 {
		return none, true, nil
	}
	w.decoded = true
	if x.Rows(i) == w.rows {
		return all, true, nil
	}
	if !x.Entries() {
		s := &w.sels[depth]
		if s.list, err = x.AppendList(i, s.list[:0]); err != nil {
			return none, true, err
		}
		s.kind = selList

		return some, true, nil
	}
	c, err := w.entryCodes(p.path)
	if err != nil {
		return none, true, err
	}
	if w.idx, err = x.AppendList(i, w.idx[:0]); err != nil {
		return none, true, err
	}

	return w.entryRows(c, x.Universe(), w.idx, depth), true, nil
}

// entryCodes returns the codes of the dictionary column at path of the open
// block: those of the column when it is decoded, else the codes alone.
func (w *worker) entryCodes(path int) (*vec.Column, error) {
	if slot := path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded && w.cols[slot].Layout == vec.Dict {
		return &w.cols[slot], nil
	}
	c := &w.entryCols[path]
	if !w.entryColsOK[path] {
		if _, ok, err := w.b.DecodeCodes(w.ref(path, vec.KindString), c); err != nil || !ok {
			return nil, cmp.Or(err, part.ErrCorrupt)
		}
		w.entryColsOK[path] = true
	}

	return c, nil
}

// directoryCount returns the rows of the open block that p passes when the
// directory of an index of words holds their number: p reduces, after peeling
// settled branches of And and Or, to a listed word, a single-word settled
// prefix or the complement of either.
func (w *worker) directoryCount(p *pred) (int, bool, error) {
	if w.shared != nil || p == nil || w.x.scanText {
		return 0, false, nil
	}
	for {
		switch p.kind {
		case predAnd:
			var open *pred
			byDir := false
			for _, a := range p.args {
				switch w.decide(a) {
				case none:
					return 0, false, nil
				case all:
					if !byDir && w.settledByDirectory(a) {
						byDir = true
					}

					continue
				default:
					if open != nil {
						return 0, false, nil
					}
					open = a
				}
			}
			if open == nil {
				if byDir {
					return w.rows, true, nil
				}

				return 0, false, nil
			}
			p = open
		case predOr:
			var open *pred
			for _, a := range p.args {
				switch w.decide(a) {
				case all:
					if w.settledByDirectory(a) {
						return w.rows, true, nil
					}

					return 0, false, nil
				case none:
					continue
				default:
					if open != nil {
						return 0, false, nil
					}
					open = a
				}
			}
			if open == nil {
				return 0, false, nil
			}
			p = open
		case predNot:
			n, ok, err := w.directoryCount(p.args[0])
			if !ok || err != nil {
				return 0, false, err
			}
			rows := w.rows
			if p.within {
				// A field negation has a single match child. Its directory
				// counts matching rows among the strings at this path.
				rows = w.ref(p.path, vec.KindString).Count
			}
			if n > rows {
				return 0, false, part.ErrCorrupt
			}

			return rows - n, true, nil
		case predStr:
			if p.prefixed {
				x, _, lo, hi, ok, err := w.listedPrefix(p)
				if !ok || err != nil || lo == hi {
					return 0, false, err
				}
				if hi-lo == 1 {
					return x.Rows(lo), true, nil
				}
				for i := lo; i < hi; i++ {
					if x.Rows(i) == w.rows {
						return w.rows, true, nil
					}
				}

				return 0, false, nil
			}
			if p.wordPat {
				x, _, ids, ok, err := w.listedWordPat(p)
				if !ok || err != nil || len(ids) == 0 {
					return 0, false, err
				}
				if len(ids) == 1 {
					return x.Rows(ids[0]), true, nil
				}
				for _, id := range ids {
					if x.Rows(id) == w.rows {
						return w.rows, true, nil
					}
				}

				return 0, false, nil
			}
			x, i, ok, err := w.listedWord(p)
			if !ok || err != nil {
				return 0, false, err
			}
			if i < 0 {
				return 0, true, nil
			}

			return x.Rows(i), true, nil
		case predAny:
			return w.anyDirectoryCount(p)
		default:
			return 0, false, nil
		}
	}
}

// dictCount returns the matching row count of p in the open block using
// Block.DecodeCounts when p reduces to a single string predicate on a counted
// dictionary column (<= 256 entries), summing matching entry counts without
// reading or unpacking row codes.
func (w *worker) dictCount(p *pred) (int, bool, error) {
	if w.shared != nil || p == nil || w.x.scanText {
		return 0, false, nil
	}
	for {
		switch p.kind {
		case predAnd:
			var open *pred
			for _, a := range p.args {
				switch w.decide(a) {
				case none:
					return 0, false, nil
				case all:
					continue
				default:
					if open != nil {
						return 0, false, nil
					}
					open = a
				}
			}
			if open == nil {
				return 0, false, nil
			}
			p = open
		case predOr:
			var open *pred
			for _, a := range p.args {
				switch w.decide(a) {
				case all:
					return 0, false, nil
				case none:
					continue
				default:
					if open != nil {
						return 0, false, nil
					}
					open = a
				}
			}
			if open == nil {
				return 0, false, nil
			}
			p = open
		case predNot:
			n, ok, err := w.dictCount(p.args[0])
			if !ok || err != nil {
				return 0, false, err
			}
			rows := w.rows
			if p.within {
				rows = w.ref(p.path, vec.KindString).Count
			}
			if n > rows {
				return 0, false, part.ErrCorrupt
			}

			return rows - n, true, nil
		case predStrEq, predStr:
			return w.dictCountStr(p)
		default:
			return 0, false, nil
		}
	}
}

func (w *worker) dictCountStr(p *pred) (int, bool, error) {
	if p.lowerFallback != nil && p.lowerAnyKind && w.ref(p.path, vec.KindVariant) != nil {
		return 0, false, nil
	}
	if w.decide(p) != some {
		return 0, false, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil || !ref.Counted() {
		return 0, false, nil
	}
	counts, err := w.b.DecodeCounts(ref, &w.candText, w.dictCounts[:0])
	if err != nil {
		return 0, false, err
	}
	w.dictCounts = counts
	c := &w.candText
	if p.lowerFallback != nil && !p.lowerASCIISafe && hasHighBit(c.Data) {
		return 0, false, nil
	}
	if p.kind == predStrEq {
		code, ok := c.DictFind(p.lit.Bytes)
		if !ok {
			return 0, true, nil
		}

		return int(counts[code]), true, nil
	}
	switch p.op {
	case OpMatch:
		if !w.x.scanText && p.exact && ref.SingleTokenLower() {
			code, ok := c.DictFind(p.word)
			if !ok {
				return 0, true, nil
			}

			return int(counts[code]), true, nil
		}
		w.wordsByText++
		w.idx = p.pat.AppendMatches(w.idx[:0], c.Offsets[:len(counts)+1], c.Data)
		sum := 0
		for _, code := range w.idx {
			sum += int(counts[code])
		}

		return sum, true, nil
	case OpInSet:
		vs, neg := p.vset, p.not
		minKey, maxKey := vs.MinKey(), vs.MaxKey()
		sum := 0
		for code, cnt := range counts {
			v := c.DictValue(code)
			var hit bool
			if bytes.Compare(v, minKey) >= 0 {
				if bytes.Compare(v, maxKey) > 0 {
					if neg {
						for k := code; k < len(counts); k++ {
							sum += int(counts[k])
						}
					}

					break
				}
				hit = vs.ContainsBytes(v)
			}
			if hit != neg {
				sum += int(cnt)
			}
		}

		return sum, true, nil
	default:
		if p.isBinarySearchStr() {
			if p.op == OpNe {
				code, ok := c.DictFind(p.lit.Bytes)
				sum := ref.Count
				if ok {
					sum -= int(counts[code])
				}

				return sum, true, nil
			}
			idx, eq := c.DictFind(p.lit.Bytes)
			n := len(counts)
			var lo, hi int
			switch p.op {
			case OpLt:
				lo, hi = 0, idx
			case OpLe:
				lo, hi = 0, idx
				if eq {
					hi++
				}
			case OpGt:
				lo, hi = idx, n
				if eq {
					lo++
				}
			default: // OpGe
				lo, hi = idx, n
			}
			sum := 0
			for code := lo; code < hi; code++ {
				sum += int(counts[code])
			}

			return sum, true, nil
		}
		sum := 0
		for code, cnt := range counts {
			if p.test(c.DictValue(code)) {
				sum += int(cnt)
			}
		}

		return sum, true, nil
	}
}

// settledByDirectory reports whether p, already known to decide all in the
// open block, reached all via a WordIndex directory count.
func (w *worker) settledByDirectory(p *pred) bool {
	switch p.kind {
	case predStr:
		if (!p.exact && !p.prefixed && !p.wordPat) || p.probe == 0 {
			return false
		}
		if w.wordAt[p.probe] <= 0 && w.prefixAt[p.probe].state != prefixRange && w.patAt[p.probe].state != patMatched {
			return false
		}

		return w.listedDecide(p) == all
	case predAny:
		if p.probe == 0 {
			return false
		}

		return w.sharedAt[p.probe].state == sharedAll
	case predOr, predAnd:
		for _, a := range p.args {
			if w.settledByDirectory(a) {
				return true
			}
		}
	}

	return false
}

// columnWords returns the index of the words of the string column at the
// path of p in the open block, nil when it has none or the lists may not
// answer for it.
func (w *worker) columnWords(p *pred) (*part.WordIndex, *part.ColumnRef, error) {
	if p.kind != predStr || p.op != OpMatch || (len(p.tokens) == 0 && !p.prefixed) || w.shared != nil || w.x.scanText {
		return nil, nil, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		return nil, nil, nil
	}
	x, err := w.b.Words(ref)

	return x, ref, err
}

// candidates sets w.cands to the values of the column of x that hold every
// token of p that x lists, ascending, and reports false when it lists none
// or when the directory already shows a single listed word in a flat column
// exceeds one in share of ref.Count.
func (w *worker) candidates(p *pred, ref *part.ColumnRef, x *part.WordIndex, share int) (bool, error) {
	type hit struct{ id, rows int }
	var buf [8]hit
	hits := buf[:0]
	for _, word := range p.tokenWords {
		i, ok := x.Find(word)
		if !ok {
			continue
		}
		rows := x.Rows(i)
		if rows >= w.rows {
			continue
		}
		dup := false
		for _, h := range hits {
			if h.id == i {
				dup = true

				break
			}
		}
		if !dup {
			hits = append(hits, hit{id: i, rows: rows})
		}
	}
	if len(hits) == 0 {
		return false, nil
	}
	if len(hits) == 1 && !x.Entries() && hits[0].rows*share > ref.Count {
		return false, nil
	}
	// Intersect rarest words first so empty or tiny intersections stop early.
	for i := 1; i < len(hits); i++ {
		h := hits[i]
		j := i
		for ; j > 0 && hits[j-1].rows > h.rows; j-- {
			hits[j] = hits[j-1]
		}
		hits[j] = h
	}
	if x.IsGrouped() && len(hits) >= 2 {
		nGroups := x.Groups()
		words := vec.BitmapWords(nGroups)
		member := w.entryBitBuf(0, words)
		tmp := w.entryBitBuf(1, words)
		clear(member)
		var one [1]int
		one[0] = hits[0].id
		if err := x.OrWordsToGroups(one[:], member); err != nil {
			return true, err
		}
		for _, h := range hits[1:] {
			clear(tmp)
			one[0] = h.id
			if err := x.OrWordsToGroups(one[:], tmp); err != nil {
				return true, err
			}
			var anyBits uint64
			for i, word := range tmp {
				v := member[i] & word
				member[i] = v
				anyBits |= v
			}
			if anyBits == 0 {
				w.cands = w.cands[:0]

				return true, nil
			}
		}
		if x.HasGroupCounts() {
			est, err := x.CountGroupBitmap(member)
			if err != nil {
				return true, err
			}
			if est == 0 {
				w.cands = w.cands[:0]

				return true, nil
			}
			if est*share > ref.Count {
				return false, nil
			}
		}
		var err error
		w.cands, err = x.AppendGroupBitmapRows(member, w.cands[:0])

		return true, err
	}
	var err error
	if w.cands, err = x.AppendList(hits[0].id, w.cands[:0]); err != nil || len(w.cands) == 0 {
		return true, err
	}
	for _, h := range hits[1:] {
		if w.other, err = x.AppendList(h.id, w.other[:0]); err != nil {
			return true, err
		}
		if w.cands = intersectLists(w.cands, w.other); len(w.cands) == 0 {
			return true, nil
		}
	}

	return true, nil
}

// evalCandidates selects the rows that match p, a text match whose tokens
// the open block lists some of, by testing only the values that hold them;
// it reports false when it does not apply.
func (w *worker) evalCandidates(p *pred, depth int) (verdict, bool, error) {
	x, ref, err := w.columnWords(p)
	if x == nil || err != nil {
		return none, false, err
	}
	if ok, err := w.candidates(p, ref, x, 2); !ok || err != nil {
		return none, false, err
	}
	// Candidates that are most of the values, as those of a word in every
	// row are, cost more picked from their pages than the whole column
	// decoded: the search of the text takes them all.
	values := ref.Count
	if x.Entries() {
		values = x.Universe()
	}
	if 2*len(w.cands) > values {
		return none, false, nil
	}
	w.decoded = true
	w.wordsByText++
	if len(w.cands) == 0 {
		return none, true, nil
	}
	if err := w.testCandidates(p, ref, x.Entries()); err != nil {
		return none, true, err
	}
	if !x.Entries() {
		if len(w.cands) == 0 {
			return none, true, nil
		}
		s := &w.sels[depth]
		s.list, s.kind = append(s.list[:0], w.cands...), selList

		return some, true, nil
	}
	c, err := w.entryCodes(p.path)
	if err != nil {
		return none, true, err
	}

	return w.entryRows(c, x.Universe(), w.cands, depth), true, nil
}

// testCandidates keeps in w.cands the values of the column of ref, rows or
// entries, that match p: from the decoded column when the block has it,
// else from the pages that hold them.
func (w *worker) testCandidates(p *pred, ref *part.ColumnRef, entries bool) error {
	out := w.cands[:0]
	if slot := p.path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded {
		c := &w.cols[slot]
		value := c.Bytes
		if entries {
			value = c.DictValue
		}
		m := p.pat.Matcher()
		defer m.Close()
		for _, v := range w.cands {
			if m.Match(value(int(v))) {
				out = append(out, v)
			}
		}
		w.cands = out

		return nil
	}
	if !ref.Paged() && !ref.Blob() {
		if used, err := w.b.PackedTextOf(ref, w.cands, &w.candText); err != nil {
			return err
		} else if used {
			t := &w.candText
			m := p.pat.Matcher()
			defer m.Close()
			for k, v := range w.cands {
				if m.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
					out = append(out, v)
				}
			}
			w.cands = out

			return nil
		}
		ok, err := w.b.DecodeEntries(ref, &w.candText)
		if err != nil || !ok {
			return cmp.Or(err, part.ErrCorrupt)
		}
		t := &w.candText
		m := p.pat.Matcher()
		defer m.Close()
		for _, v := range w.cands {
			if m.Match(t.Bytes(int(v))) {
				out = append(out, v)
			}
		}
		w.cands = out

		return nil
	}
	read, pages, err := w.b.TextOf(ref, w.cands, &w.candText)
	if err != nil {
		return err
	}
	w.pagesRead += int64(read)
	w.pagesSkipped += int64(pages - read)
	t := &w.candText
	m := p.pat.Matcher()
	defer m.Close()
	for k, v := range w.cands {
		if m.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
			out = append(out, v)
		}
	}
	w.cands = out

	return nil
}

// narrowRows keeps in rows, ascending rows of the open block, those that
// hold every token of p that the flat column of x lists, and reports
// whether that settles p: a whole word that x lists.
func (w *worker) narrowRows(p *pred, x *part.WordIndex, rows []uint32) ([]uint32, bool, error) {
	if p.exact {
		if i, ok := x.Find(p.word); ok {
			var err error
			w.other, err = x.AppendList(i, w.other[:0])

			return intersectLists(rows, w.other), true, err
		}
		if x.CanSettlePrefix(p.word) {
			return rows[:0], true, nil
		}
	}
	if p.prefixed {
		if _, _, lo, hi, ok, err := w.listedPrefix(p); err != nil {
			return rows, false, err
		} else if ok {
			if lo == hi {
				return rows[:0], true, nil
			}
			w.other, err = x.AppendRange(lo, hi, w.other[:0])

			return intersectLists(rows, w.other), true, err
		}
	}
	if p.wordPat {
		if _, _, ids, ok, err := w.listedWordPat(p); err != nil {
			return rows, false, err
		} else if ok {
			if len(ids) == 0 {
				return rows[:0], true, nil
			}
			w.other, err = x.AppendWords(ids, w.other[:0])

			return intersectLists(rows, w.other), true, err
		}
	}
	if x.IsGrouped() && len(p.tokenWords) >= 2 {
		var idsBuf [8]int
		ids := idsBuf[:0]
		for _, word := range p.tokenWords {
			i, ok := x.Find(word)
			if !ok {
				continue
			}
			ids = append(ids, i)
		}
		if len(ids) >= 2 {
			nGroups := x.Groups()
			words := vec.BitmapWords(nGroups)
			member := w.entryBitBuf(0, words)
			tmp := w.entryBitBuf(1, words)
			clear(member)
			var one [1]int
			one[0] = ids[0]
			if err := x.OrWordsToGroups(one[:], member); err != nil {
				return rows, false, err
			}
			for _, id := range ids[1:] {
				clear(tmp)
				one[0] = id
				if err := x.OrWordsToGroups(one[:], tmp); err != nil {
					return rows, false, err
				}
				var anyBits uint64
				for i, word := range tmp {
					v := member[i] & word
					member[i] = v
					anyBits |= v
				}
				if anyBits == 0 {
					return rows[:0], false, nil
				}
			}
			var err error
			rows, err = x.FilterRowsByGroupBitmap(member, rows)

			return rows, false, err
		}
	}
	for _, word := range p.tokenWords {
		i, ok := x.Find(word)
		if !ok {
			continue
		}
		var err error
		if w.other, err = x.AppendList(i, w.other[:0]); err != nil {
			return rows, false, err
		}
		if rows = intersectLists(rows, w.other); len(rows) == 0 {
			break
		}
	}

	return rows, false, nil
}

// intersectLists keeps in a, ascending, the values that b holds too.
func intersectLists(a, b []uint32) []uint32 {
	n, j := 0, 0
	for _, v := range a {
		for j < len(b) && b[j] < v {
			j++
		}
		if j == len(b) {
			break
		}
		if b[j] == v {
			a[n] = v
			n++
		}
	}

	return a[:n]
}

// probeSharedWords looks up p in the open block's shared small-column WordIndex
// directory (caching per probe for the open block). When smallExcluded is true,
// positive matches fall back to scanning non-excluded small columns while
// directory-proved absence still skips all small columns.
func (w *worker) probeSharedWords(p *pred, smallExcluded bool) (state uint8, sx *part.WordIndex, lo, hi int, err error) {
	if w.shared != nil || w.x.scanText || (!p.exact && !p.prefixed && !p.wordPat && len(p.tokenWords) == 0) {
		return sharedFallback, nil, 0, 0, nil
	}
	if p.probe > 0 {
		if e := w.sharedAt[p.probe]; e.state != sharedUnknown {
			if e.state == sharedFallback || e.state == sharedAbsent {
				return e.state, nil, 0, 0, nil
			}
			sx, err = w.b.SharedWords()

			return e.state, sx, int(e.lo), int(e.hi), err
		}
	}
	sx, err = w.b.SharedWords()
	if err != nil || sx == nil {
		if p.probe > 0 && err == nil {
			w.sharedAt[p.probe].state = sharedFallback
		}

		return sharedFallback, nil, 0, 0, err
	}
	cache := func(st uint8, l, h int) (uint8, *part.WordIndex, int, int, error) {
		if p.probe > 0 {
			w.sharedAt[p.probe] = sharedWordEntry{state: st, lo: int32(l), hi: int32(h)}
		}

		return st, sx, l, h, nil
	}
	switch {
	case p.exact:
		i, ok := sx.Find(p.word)
		if !ok {
			if sx.CanSettlePrefix(p.word) {
				return cache(sharedAbsent, 0, 0)
			}

			return cache(sharedFallback, 0, 0)
		}
		if smallExcluded {
			return cache(sharedFallback, 0, 0)
		}
		if sx.Rows(i) == w.rows {
			return cache(sharedAll, i, i+1)
		}

		return cache(sharedRange, i, i+1)
	case p.prefixed:
		if !sx.CanSettlePrefix(p.prefix) {
			return cache(sharedFallback, 0, 0)
		}
		lo, hi = sx.FindPrefix(p.prefix)
		if lo == hi {
			return cache(sharedAbsent, 0, 0)
		}
		if smallExcluded || (p.prefixIK && sx.HasNonASCIIWord(lo, hi)) {
			return cache(sharedFallback, 0, 0)
		}
		if hi-lo > maxUnionLists && sx.ListBytes(lo, hi) > w.rows*8 {
			return cache(sharedFallback, 0, 0)
		}
		if hi-lo == 1 && sx.Rows(lo) == w.rows {
			return cache(sharedAll, lo, hi)
		}

		return cache(sharedRange, lo, hi)
	case p.wordPat:
		if !sx.CanSettlePattern(&p.pat) {
			return cache(sharedFallback, 0, 0)
		}
		from := len(w.patIDs)
		ids, sawNonASCII := sx.AppendMatchingWordsChecked(w.patIDs, &p.pat)
		w.patIDs = ids
		matched := ids[from:]
		if p.wordPatIK && sawNonASCII {
			w.patIDs = w.patIDs[:from]

			return cache(sharedFallback, 0, 0)
		}
		if len(matched) == 0 {
			return cache(sharedAbsent, 0, 0)
		}
		if smallExcluded || (len(matched) > maxUnionLists && sx.ListBytesIDs(matched) > w.rows*8) {
			w.patIDs = w.patIDs[:from]

			return cache(sharedFallback, 0, 0)
		}
		for _, id := range matched {
			if sx.Rows(id) == w.rows {
				return cache(sharedAll, from, len(w.patIDs))
			}
		}

		return cache(sharedWords, from, len(w.patIDs))
	default:
		for _, word := range p.tokenWords {
			if _, ok := sx.Find(word); !ok && sx.CanSettlePrefix(word) {
				return cache(sharedAbsent, 0, 0)
			}
		}

		return cache(sharedFallback, 0, 0)
	}
}

// sharedPhraseEmpty checks whether a multi-word predAny pattern's listed words
// in sx have an empty row intersection, proving no small column can hold every
// word of the pattern in the same row.
func (w *worker) sharedPhraseEmpty(p *pred, sx *part.WordIndex) (bool, error) {
	if len(p.tokenWords) < 2 {
		return false, nil
	}
	type hit struct{ id, rows int }
	var buf [8]hit
	hits := buf[:0]
	for _, word := range p.tokenWords {
		i, ok := sx.Find(word)
		if !ok {
			continue
		}
		rows := sx.Rows(i)
		if rows >= w.rows {
			continue
		}
		dup := false
		for _, h := range hits {
			if h.id == i {
				dup = true

				break
			}
		}
		if !dup {
			hits = append(hits, hit{id: i, rows: rows})
		}
	}
	if len(hits) < 2 {
		return false, nil
	}
	for i := 1; i < len(hits); i++ {
		h := hits[i]
		j := i
		for ; j > 0 && hits[j-1].rows > h.rows; j-- {
			hits[j] = hits[j-1]
		}
		hits[j] = h
	}
	if sx.IsGrouped() {
		nGroups := sx.Groups()
		words := vec.BitmapWords(nGroups)
		member := w.entryBitBuf(0, words)
		tmp := w.entryBitBuf(1, words)
		clear(member)
		var one [1]int
		one[0] = hits[0].id
		if err := sx.OrWordsToGroups(one[:], member); err != nil {
			return false, err
		}
		for _, h := range hits[1:] {
			clear(tmp)
			one[0] = h.id
			if err := sx.OrWordsToGroups(one[:], tmp); err != nil {
				return false, err
			}
			var anyBits uint64
			for i, word := range tmp {
				v := member[i] & word
				member[i] = v
				anyBits |= v
			}
			if anyBits == 0 {
				return true, nil
			}
		}

		return false, nil
	}
	var err error
	if w.cands, err = sx.AppendList(hits[0].id, w.cands[:0]); err != nil || len(w.cands) == 0 {
		return len(w.cands) == 0, err
	}
	for _, h := range hits[1:] {
		if w.other, err = sx.AppendList(h.id, w.other[:0]); err != nil {
			return false, err
		}
		if w.cands = intersectLists(w.cands, w.other); len(w.cands) == 0 {
			return true, nil
		}
	}

	return false, nil
}

// anyDirectoryCount returns the matching row count of predAny p in the open
// block from a WordIndex directory alone when only one disjoint indexed source
// (either the shared small-column WordIndex or a single own-filter indexed
// column) survives token filters and no numeric column can match.
func (w *worker) anyDirectoryCount(p *pred) (int, bool, error) {
	if w.shared != nil || w.x.scanText || (!p.exact && !p.prefixed && !p.wordPat) {
		return 0, false, nil
	}
	if w.filtersRuleOut(p) {
		return 0, false, nil
	}
	if p.numbered {
		if may, err := w.b.MayContainNumber(p.number); may || err != nil {
			return 0, false, err
		}
	}
	sp, err := w.anySearchProbe(p)
	if err != nil {
		return 0, false, err
	}
	if !sp.Filtered && !w.b.HasSharedWords() {
		return 0, false, nil
	}
	ownSkipped := 0
	if sp.Filtered {
		ownSkipped = sp.OwnSkipped
	}
	recordSkipped := func() {
		if !sp.Filtered {
			return
		}
		w.unsearched += int64(ownSkipped)
		if !sp.SharedMay {
			w.unsearched += int64(w.b.CountSmallStringColumns(sp.OwnMask, w.excludedBitmap()))
		}
	}
	smallLive := sp.SharedMay && w.b.HasSmallStringColumn(sp.OwnMask, w.excludedBitmap())
	var sharedState uint8
	var sx *part.WordIndex
	var lo, hi int
	if smallLive {
		smallExcluded := len(w.excludedIDs) > 0 && w.b.AnySmallExcluded(sp.OwnMask, w.excludedIDs)
		sharedState, sx, lo, hi, err = w.probeSharedWords(p, smallExcluded)
		if err != nil {
			return 0, false, err
		}
		if sharedState == sharedAll {
			recordSkipped()

			return w.rows, true, nil
		}
		if sharedState == sharedFallback {
			return 0, false, nil
		}
		if sharedState == sharedAbsent {
			smallLive = false
		}
	}
	// Filter own-filter candidates for constants and ruled-out shared dicts.
	ownCount := 0
	var onlyOwn *part.ColumnRef
	for _, ref := range sp.OwnRefs {
		inside := ref.Kind == vec.KindVariant
		if ref.Const() {
			if !w.holds(p, inside, ref.ConstBytes()) {
				continue
			}
			if ref.Count == w.rows {
				recordSkipped()

				return w.rows, true, nil
			}
		}
		if !inside && ref.Shared() && !(p.exact && ref.SingleTokenLower()) {
			if d, ok := w.p.Dictionary(ref.PathID); ok && w.verdictsOf(p, d).layoutNone {
				continue
			}
		}
		ownCount++
		onlyOwn = ref
	}
	if smallLive {
		if ownCount == 0 && sharedState == sharedRange && hi-lo == 1 {
			recordSkipped()

			return sx.Rows(lo), true, nil
		}
		if ownCount == 0 && sharedState == sharedWords && hi-lo == 1 {
			recordSkipped()

			return sx.Rows(w.patIDs[lo]), true, nil
		}

		return 0, false, nil
	}
	if ownCount == 0 {
		recordSkipped()

		return 0, true, nil
	}
	if ownCount > 1 {
		return 0, false, nil
	}
	x, err := w.b.Words(onlyOwn)
	if x == nil || err != nil {
		return 0, false, err
	}
	if p.exact {
		i, ok := x.Find(p.word)
		if !ok {
			if x.CanSettlePrefix(p.word) {
				recordSkipped()

				return 0, true, nil
			}

			return 0, false, nil
		}
		recordSkipped()

		return x.Rows(i), true, nil
	}
	if p.prefixed {
		if !x.CanSettlePrefix(p.prefix) {
			return 0, false, nil
		}
		lo, hi = x.FindPrefix(p.prefix)
		if lo == hi {
			recordSkipped()

			return 0, true, nil
		}
		if hi-lo == 1 && !(p.prefixIK && x.HasNonASCIIWord(lo, hi)) {
			recordSkipped()

			return x.Rows(lo), true, nil
		}

		return 0, false, nil
	}
	if !x.CanSettlePattern(&p.pat) {
		return 0, false, nil
	}
	from := len(w.patIDs)
	ids, sawNonASCII := x.AppendMatchingWordsChecked(w.patIDs, &p.pat)
	matched := ids[from:]
	w.patIDs = ids[:from]
	if p.wordPatIK && sawNonASCII {
		return 0, false, nil
	}
	if len(matched) == 0 {
		recordSkipped()

		return 0, true, nil
	}
	if len(matched) == 1 {
		recordSkipped()

		return x.Rows(matched[0]), true, nil
	}
	for _, id := range matched {
		if x.Rows(id) == w.rows {
			recordSkipped()

			return w.rows, true, nil
		}
	}

	return 0, false, nil
}

// anyListed marks in m the rows of the open block whose value in the column
// of ref holds p, searched in every column, when the column's index of words
// settles an exact word or single-token prefix or narrows a non-exact pattern
// with token words to a sparse set of candidates; it reports whether it
// handled the column, whether any row matched, and whether every row did.
func (w *worker) anyListed(p *pred, ref *part.ColumnRef, inside bool, m []uint8, depth int) (handled, found, every bool, err error) {
	if w.x.scanText || (!p.exact && !p.prefixed && !p.wordPat && (inside || len(p.tokenWords) == 0)) {
		return false, false, false, nil
	}
	x, err := w.b.Words(ref)
	if x == nil || err != nil {
		return false, false, false, err
	}
	if p.wordPat {
		if !x.CanSettlePattern(&p.pat) {
			return false, false, false, nil
		}
		from := len(w.patIDs)
		ids, sawNonASCII := x.AppendMatchingWordsChecked(w.patIDs, &p.pat)
		w.patIDs = ids
		matched := ids[from:]
		if p.wordPatIK && sawNonASCII {
			w.patIDs = w.patIDs[:from]

			return false, false, false, nil
		}
		if len(matched) == 0 {
			w.patIDs = w.patIDs[:from]
			w.wordsByList++

			return true, false, false, nil
		}
		if !patUseLists(x, ref, matched) {
			w.patIDs = w.patIDs[:from]

			return false, false, false, nil
		}
		w.wordsByList++
		w.decoded = true
		for _, id := range matched {
			if x.Rows(id) == w.rows {
				w.patIDs = w.patIDs[:from]

				return true, true, true, nil
			}
		}
		w.idx2, err = x.AppendWords(matched, w.idx2[:0])
		w.patIDs = w.patIDs[:from]
		if err != nil {
			return true, false, false, err
		}
		if len(w.idx2) == 0 {
			return true, false, false, nil
		}
		if !x.Entries() {
			if len(w.idx2) == w.rows {
				return true, true, true, nil
			}
			for _, r := range w.idx2 {
				m[r] = 0xFF
			}

			return true, true, false, nil
		}
		c := &w.anyCode
		if _, ok, err := w.b.DecodeCodes(ref, c); err != nil || !ok {
			return true, false, false, cmp.Or(err, part.ErrCorrupt)
		}
		w.markEntryRows(c, x.Universe(), w.idx2, m, depth)

		return true, true, false, nil
	}
	if p.exact || p.prefixed {
		var lo, hi int
		if p.exact {
			i, ok := x.Find(p.word)
			if !ok {
				if x.CanSettlePrefix(p.word) {
					w.wordsByList++

					return true, false, false, nil
				}

				return false, false, false, nil
			}
			lo, hi = i, i+1
		} else {
			if !x.CanSettlePrefix(p.prefix) {
				return false, false, false, nil
			}
			lo, hi = x.FindPrefix(p.prefix)
			if lo == hi {
				w.wordsByList++

				return true, false, false, nil
			}
			if (p.prefixIK && x.HasNonASCIIWord(lo, hi)) || !prefixUseLists(x, ref, lo, hi) {
				return false, false, false, nil
			}
		}
		w.wordsByList++
		w.decoded = true
		if hi-lo == 1 && x.Rows(lo) == w.rows {
			return true, true, true, nil
		}
		if w.idx2, err = x.AppendRange(lo, hi, w.idx2[:0]); err != nil {
			return true, false, false, err
		}
		if len(w.idx2) == 0 {
			return true, false, false, nil
		}
		if !x.Entries() {
			if len(w.idx2) == w.rows {
				return true, true, true, nil
			}
			for _, r := range w.idx2 {
				m[r] = 0xFF
			}

			return true, true, false, nil
		}
		c := &w.anyCode
		if _, ok, err := w.b.DecodeCodes(ref, c); err != nil || !ok {
			return true, false, false, cmp.Or(err, part.ErrCorrupt)
		}
		w.markEntryRows(c, x.Universe(), w.idx2, m, depth)

		return true, true, false, nil
	}
	ok, err := w.candidates(p, ref, x, 8)
	if !ok || err != nil {
		return false, false, false, err
	}
	if len(w.cands) == 0 {
		w.wordsByList++
		w.decoded = true

		return true, false, false, nil
	}
	values := ref.Count
	if x.Entries() {
		values = x.Universe()
	}
	if len(w.cands)*8 > values {
		return false, false, false, nil
	}
	if !ref.Paged() && !ref.Blob() {
		used, err := w.b.PackedTextOf(ref, w.cands, &w.candText)
		if err != nil {
			return true, false, false, err
		}
		w.decoded = true
		w.wordsByText++
		t := &w.candText
		out := w.cands[:0]
		pm := p.pat.Matcher()
		defer pm.Close()
		if used {
			for k, v := range w.cands {
				if pm.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
					out = append(out, v)
				}
			}
		} else {
			ok, err := w.b.DecodeEntries(ref, t)
			if err != nil || !ok {
				return true, false, false, cmp.Or(err, part.ErrCorrupt)
			}
			for _, v := range w.cands {
				if pm.Match(t.Bytes(int(v))) {
					out = append(out, v)
				}
			}
		}
		w.cands = out
	} else {
		read, pages, err := w.b.TextOf(ref, w.cands, &w.candText)
		if err != nil {
			return true, false, false, err
		}
		w.decoded = true
		w.wordsByText++
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		out := w.cands[:0]
		pm := p.pat.Matcher()
		defer pm.Close()
		for k, v := range w.cands {
			if pm.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
				out = append(out, v)
			}
		}
		w.cands = out
	}
	if len(w.cands) == 0 {
		return true, false, false, nil
	}
	if !x.Entries() {
		for _, r := range w.cands {
			m[r] = 0xFF
		}

		return true, true, false, nil
	}
	c := &w.anyCode
	if _, ok, err := w.b.DecodeCodes(ref, c); err != nil || !ok {
		return true, false, false, cmp.Or(err, part.ErrCorrupt)
	}
	w.markEntryRows(c, x.Universe(), w.cands, m, depth)

	return true, true, false, nil
}

// unlistedTokenHashes appends to dst the token hashes of p that are not listed
// in ref's WordIndex (and therefore belong to ref's unlisted-token page-mask
// filter). It reports absent == true when the WordIndex proves a required word
// is absent from the column.
func (w *worker) unlistedTokenHashes(p *pred, ref *part.ColumnRef, dst []uint64) (hashes []uint64, absent bool, err error) {
	if len(p.tokens) == 0 {
		return dst, false, nil
	}
	// Exact single-word predicates already missed evalListed/anyListed, so
	// their single token is guaranteed unlisted without another directory lookup.
	if p.exact {
		return append(dst, p.tokens...), false, nil
	}
	x, err := w.b.Words(ref)
	if err != nil {
		return nil, false, err
	}
	if x == nil {
		return append(dst, p.tokens...), false, nil
	}
	if len(p.tokens) != len(p.tokenWords) {
		return dst, false, nil
	}
	for i, word := range p.tokenWords {
		if _, listed := x.Find(word); listed {
			continue
		}
		if x.CanSettlePrefix(word) {
			return nil, true, nil
		}
		dst = append(dst, p.tokens[i])
	}

	return dst, false, nil
}

// evalPageFiltered evaluates an OpMatch string predicate on a paged column
// carrying an unlisted-token page-mask filter by probing the filter header,
// skipping non-matching pages, and streaming only matching pages through a
// single reusable page buffer without allocating a full-column Data slice.
func (w *worker) evalPageFiltered(p *pred, depth int) (verdict, bool, error) {
	if p.op != OpMatch || len(p.tokens) == 0 || w.shared != nil || w.x.scanText {
		return none, false, nil
	}
	if p.lowerFallback != nil && !p.lowerASCIISafe {
		return none, false, nil
	}
	if slot := p.path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded {
		return none, false, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil || !ref.HasPageFilter() {
		return none, false, nil
	}
	var hashBuf [8]uint64
	hashes, absent, err := w.unlistedTokenHashes(p, ref, hashBuf[:0])
	if err != nil {
		return none, true, err
	}
	if absent {
		w.wordsByList++

		return none, true, nil
	}
	if len(hashes) == 0 {
		return none, false, nil
	}
	w.idx2 = w.idx2[:0]
	read, pages, values, err := w.b.ScanFilteredPages(ref, hashes, func(firstVal int, offsets []uint32, data []byte) {
		w.idx = p.pat.AppendMatches(w.idx[:0], offsets, data)
		for _, local := range w.idx {
			w.idx2 = append(w.idx2, uint32(firstVal)+local)
		}
	})
	if err != nil {
		return none, true, err
	}
	w.wordsByText++
	w.pagesRead += int64(read)
	w.pagesSkipped += int64(pages - read)
	if read > 0 {
		w.decoded = true
	}

	return w.pageFilteredVerdict(p.path, ref, values, depth)
}

// evalWordRows evaluates an OpMatch string predicate on an unindexed paged
// flat column carrying sampled word-row postings, decoding only the pages
// holding candidate rows.
func (w *worker) evalWordRows(p *pred, depth int) (verdict, bool, error) {
	if p.op != OpMatch || len(p.tokens) == 0 || w.shared != nil || w.x.scanText {
		return none, false, nil
	}
	if p.lowerFallback != nil && !p.lowerASCIISafe {
		return none, false, nil
	}
	if slot := p.path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded {
		return none, false, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil || ref.Indexed() || !ref.HasWordRows() || (!ref.Paged() && !ref.Blob()) {
		return none, false, nil
	}
	cands, hit, err := w.b.TokenRows(ref, p.tokens, w.cands[:0])
	if err != nil {
		return none, true, err
	}
	if !hit {
		return none, false, nil
	}
	w.cands = cands
	if len(cands) == 0 {
		return none, true, nil
	}
	if len(cands) > w.rows/4 {
		return none, false, nil
	}
	if ref.Count < w.rows {
		valid, err := w.presence(p.path, vec.KindString)
		if err != nil {
			return none, true, err
		}
		if valid != nil {
			w.cands = vec.IndexesAndBitmap(w.cands, valid)
			if len(w.cands) == 0 {
				return none, true, nil
			}
		}
	}
	w.decoded = true
	w.wordsByText++
	if err := w.testCandidates(p, ref, false); err != nil {
		return none, true, err
	}
	if len(w.cands) == 0 {
		return none, true, nil
	}
	if len(w.cands) == w.rows {
		return all, true, nil
	}
	sel := &w.sels[depth]
	sel.list = append(sel.list[:0], w.cands...)
	sel.kind = selList

	return some, true, nil
}

// pageFilteredVerdict converts matching value or dictionary entry IDs in
// w.idx2 (produced by a streaming page-filtered scan of column path) into a
// filter verdict and selection at depth.
func (w *worker) pageFilteredVerdict(path int, ref *part.ColumnRef, values, depth int) (verdict, bool, error) {
	if len(w.idx2) == 0 {
		return none, true, nil
	}
	if ref.Dict() {
		if len(w.idx2) == values {
			if ref.Count == w.rows {
				return all, true, nil
			}
			valid, err := w.presence(path, vec.KindString)
			if err != nil {
				return none, true, err
			}
			if valid == nil {
				return all, true, nil
			}
			vec.MaskFromBitmap(w.mask(depth), valid)

			return some, true, nil
		}
		c, err := w.entryCodes(path)
		if err != nil {
			return none, true, err
		}

		return w.entryRows(c, values, w.idx2, depth), true, nil
	}
	if ref.Count == w.rows {
		if len(w.idx2) == w.rows {
			return all, true, nil
		}
		s := &w.sels[depth]
		s.list = append(s.list[:0], w.idx2...)
		s.kind = selList

		return some, true, nil
	}
	valid, err := w.presence(path, vec.KindString)
	if err != nil {
		return none, true, err
	}
	if valid == nil {
		if len(w.idx2) == w.rows {
			return all, true, nil
		}
		s := &w.sels[depth]
		s.list = append(s.list[:0], w.idx2...)
		s.kind = selList

		return some, true, nil
	}
	w.anyRows = valid.AppendSet(w.anyRows[:0])
	s := &w.sels[depth]
	list := s.list[:0]
	for _, v := range w.idx2 {
		list = append(list, w.anyRows[v])
	}
	s.list, s.kind = list, selList

	return some, true, nil
}

// anyPageFiltered evaluates a free-text OpMatchAny predicate on one paged
// string or variant column carrying an unlisted-token page-mask filter,
// streaming only matching pages into m.
func (w *worker) anyPageFiltered(p *pred, ref *part.ColumnRef, inside bool, m []uint8, depth int) (handled, found, every bool, err error) {
	if w.x.scanText || !ref.HasPageFilter() || len(p.tokens) == 0 {
		return false, false, false, nil
	}
	var hashBuf [8]uint64
	hashes, absent, err := w.unlistedTokenHashes(p, ref, hashBuf[:0])
	if err != nil {
		return true, false, false, err
	}
	if absent {
		w.wordsByList++

		return true, false, false, nil
	}
	if len(hashes) == 0 {
		return false, false, false, nil
	}
	w.idx2 = w.idx2[:0]
	read, pages, values, err := w.b.ScanFilteredPages(ref, hashes, func(firstVal int, offsets []uint32, data []byte) {
		w.idx = w.holders(p, inside, w.idx[:0], offsets, data)
		for _, local := range w.idx {
			w.idx2 = append(w.idx2, uint32(firstVal)+local)
		}
	})
	if err != nil {
		return true, false, false, err
	}
	w.pagesRead += int64(read)
	w.pagesSkipped += int64(pages - read)
	if read > 0 {
		w.decoded = true
		w.searched++
	}
	if len(w.idx2) == 0 {
		return true, false, false, nil
	}
	if ref.Dict() {
		if len(w.idx2) == values {
			if ref.Count == w.rows {
				return true, true, true, nil
			}
			if err := w.b.DecodePresence(ref, &w.anyCode); err != nil {
				return true, false, false, err
			}
			if w.anyCode.Valid == nil {
				return true, true, true, nil
			}
			other := w.mask(depth + 1)
			vec.MaskFromBitmap(other, w.anyCode.Valid)
			vec.MaskOr(m, m, other)

			return true, true, false, nil
		}
		codeCol := &w.anyCode
		size, ok, err := w.b.DecodeCodes(ref, codeCol)
		if err != nil || !ok || size != values {
			return true, false, false, cmp.Or(err, part.ErrCorrupt)
		}
		w.markEntryRows(codeCol, values, w.idx2, m, depth)

		return true, true, false, nil
	}
	if ref.Count == w.rows {
		if len(w.idx2) == w.rows {
			return true, true, true, nil
		}
		for _, r := range w.idx2 {
			m[r] = 0xFF
		}

		return true, true, false, nil
	}
	if err := w.b.DecodePresence(ref, &w.anyCode); err != nil {
		return true, false, false, err
	}
	if w.anyCode.Valid != nil {
		w.anyRows = w.anyCode.Valid.AppendSet(w.anyRows[:0])
		for _, v := range w.idx2 {
			m[w.anyRows[v]] = 0xFF
		}
	} else {
		for _, r := range w.idx2 {
			m[r] = 0xFF
		}
	}

	return true, true, false, nil
}

// scanWordGroupPages probes ref's page-mask filter with the union of surviving
// unlisted word hashes in g (indicated by liveMask), streams only matching
// pages through a reusable single-page buffer, and appends matching value or
// entry IDs to w.idx2 in ascending order.
func (w *worker) scanWordGroupPages(p *pred, g *wordPass, ref *part.ColumnRef, liveMask uint64) (read, pages, values int, err error) {
	var hashBuf [16]uint64
	hashes := hashBuf[:0]
	for k, i := range g.args {
		if liveMask&(uint64(1)<<k) != 0 && len(p.args[i].tokens) > 0 {
			hashes = append(hashes, p.args[i].tokens[0])
		}
	}
	w.idx2 = w.idx2[:0]
	var pageBitsBuf [256]uint64
	read, pages, values, err = w.b.ScanFilteredPagesAny(ref, hashes, func(firstVal int, offsets []uint32, data []byte) {
		n := len(offsets) - 1
		words := vec.BitmapWords(n)
		var pb vec.Bitmap
		if words <= len(pageBitsBuf) {
			pb = pageBitsBuf[:words]
		} else {
			pb = make(vec.Bitmap, words)
		}
		clear(pb)
		g.words.OrHoldersMask(pb, offsets, data, liveMask)
		for wi, word := range pb {
			base := firstVal + wi<<6
			for word != 0 {
				w.idx2 = append(w.idx2, uint32(base+bits.TrailingZeros64(word)))
				word &= word - 1
			}
		}
	})
	if err != nil {
		return read, pages, values, err
	}
	w.pagesRead += int64(read)
	w.pagesSkipped += int64(pages - read)
	if read > 0 {
		w.decoded = true
	}

	return read, pages, values, nil
}
