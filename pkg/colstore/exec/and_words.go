package exec

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// andWords intersects listed row postings and returns a bit for each argument
// it consumed. Dictionary entry IDs need translation through column codes
// and stay on the ordinary path.
func (w *worker) andWords(p *pred, depth int, have bool) (uint64, error) {
	if w.shared != nil || w.x.scanText || len(p.args) > 64 {
		return 0, nil
	}
	type term struct {
		x   *part.WordIndex
		id  int
		neg bool
	}
	var buf [8]term
	terms := buf[:0]
	var done uint64
	lead, cost := -1, 0
	for i, a := range p.args {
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
		if !ok || x.Entries() || x.Rows(id) == w.rows {
			continue
		}
		// A field negation excludes missing and non-string values. It can
		// subtract the list alone if every surviving row has a string.
		if within && w.ref(a.path, vec.KindString).Count < w.rows && !slices.ContainsFunc(p.args, func(q *pred) bool {
			return q.kind == predStr && q.path == a.path && q.exact
		}) {
			continue
		}
		if !neg {
			// Bytes read from the list plus the candidate row IDs it yields.
			if n := x.ListBytes(id, id+1) + 4*x.Rows(id); lead < 0 || n < cost {
				lead, cost = len(terms), n
			}
		}
		done |= 1 << i
		terms = append(terms, term{x, id, neg})
	}
	if len(terms) < 2 || lead < 0 {
		return 0, nil
	}
	terms[0], terms[lead] = terms[lead], terms[0]
	acc := &w.sels[depth]
	w.decoded = true
	for i, t := range terms {
		if err := w.x.check(); err != nil {
			return 0, err
		}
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
			for i, word := range dst {
				acc.bits[i] &^= word
			}
		}
		if i+1 < len(terms) && w.empty(acc) {
			break
		}
	}

	return done, nil
}
