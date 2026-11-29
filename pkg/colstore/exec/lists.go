package exec

import (
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A block's large text columns list the rows of their frequent words (see
// part.WordIndex). A whole word that a column lists is answered from its
// list, which reads no text, and a count of its rows from the directory,
// which reads no list.

// listedWord returns the index of the words of the column that p, a match
// of one column, searches in the open block, and the number of p's word in
// it, when p is a whole word that the index lists. It looks a word up once
// a block.
func (w *worker) listedWord(p *pred) (*part.WordIndex, int, bool, error) {
	if !p.exact || p.kind != predStr || w.shared != nil || w.x.scanText || w.wordAt[p.probe] < 0 {
		return nil, 0, false, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		w.wordAt[p.probe] = -1

		return nil, 0, false, nil
	}
	x, err := w.b.Words(ref)
	if err != nil || x == nil {
		w.wordAt[p.probe] = -1

		return nil, 0, false, err
	}
	if at := w.wordAt[p.probe]; at > 0 {
		return x, int(at - 1), true, nil
	}
	i, ok := x.Find(p.token)
	if !ok {
		w.wordAt[p.probe] = -1

		return nil, 0, false, nil
	}
	w.wordAt[p.probe] = int32(i + 1)
	w.wordsByList++

	return x, i, true, nil
}

// isListed reports whether the open block lists the word of p.
func (w *worker) isListed(p *pred) (bool, error) {
	_, _, ok, err := w.listedWord(p)

	return ok, err
}

// listedAll reports whether p is a whole word that every row of the open
// block holds, by the directory of its index of words; an error it meets
// goes to w.fault.
func (w *worker) listedAll(p *pred) bool {
	x, i, ok, err := w.listedWord(p)
	if err != nil {
		w.fault = err
	}

	return ok && x.Rows(i) == w.rows
}

// evalListed selects the rows that hold p, a whole word that the open block
// lists, from its list; it reports false for another node.
func (w *worker) evalListed(p *pred, depth int) (verdict, bool, error) {
	x, i, ok, err := w.listedWord(p)
	if !ok || err != nil {
		return none, false, err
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
		s.listed = true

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
		if _, _, err := w.b.DecodeCodes(w.ref(path, vec.KindString), c); err != nil {
			return nil, err
		}
		w.entryColsOK[path] = true
	}

	return c, nil
}

// directoryCount returns the rows of the open block that p passes when the
// directory of an index of words holds their number: p a whole word that it
// lists, alone or beside nodes that pass every row.
func (w *worker) directoryCount(p *pred) (int, bool, error) {
	if p.kind == predAnd {
		var word *pred
		for _, a := range p.args {
			if w.decide(a) == all {
				continue
			}
			if word != nil {
				return 0, false, nil
			}
			word = a
		}
		if word == nil {
			return 0, false, nil
		}
		p = word
	}
	x, i, ok, err := w.listedWord(p)
	if !ok || err != nil {
		return 0, false, err
	}

	return x.Rows(i), true, nil
}
