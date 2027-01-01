package exec

import (
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

// partWordNarrow holds a part-specific simplified word filter and matching
// token pushdown produced when SEC_PART_WORD_COUNTS proves one or more branches
// dead (or universally satisfied) without settling the whole part count.
type partWordNarrow struct {
	plan *groupWordPlan
	opts colstore.ScanOptions
}

type pwcKind uint8

const (
	pwcOpen  pwcKind = iota // count not settled; node holds original or narrowed predicate
	pwcNone                 // proven 0 rows across the entire part
	pwcAll                  // proven partRows across the entire part
	pwcExact                // proven exact row count in rows (0 < rows < partRows); node != nil
)

type pwcRes struct {
	kind     pwcKind
	rows     uint64
	node     *pred // non-nil whenever kind == pwcOpen || kind == pwcExact
	narrowed bool
}

// evalPwcTree algebraically evaluates a single-path boolean word filter tree
// against a part's SEC_PART_WORD_COUNTS, settling exact counts when possible
// and pruning dead/tautological branches otherwise.
func evalPwcTree(n *pred, pwc *part.PartWordCounts, partRows uint64) (pwcRes, error) {
	colRows := pwc.ColRows()
	if colRows > partRows {
		return pwcRes{}, part.ErrCorrupt
	}

	return evalPwcNode(n, pwc, colRows, partRows)
}

func evalPwcNode(n *pred, pwc *part.PartWordCounts, colRows, partRows uint64) (pwcRes, error) {
	switch n.kind {
	case predStr:
		if n.lowerFallback != nil && !n.lowerASCIISafe && !pwc.AllASCII() {
			return pwcRes{kind: pwcOpen, node: n}, nil
		}
		var matched uint64
		var settled bool
		switch {
		case n.exact:
			matched, settled = pwc.Find(n.word)
		case n.prefixed:
			matched, settled = pwc.SettlePrefix(n.prefix, n.prefixIK)
		case n.wordPat:
			matched, settled = pwc.SettlePattern(&n.pat, n.wordPatIK)
		}
		if !settled {
			return pwcRes{kind: pwcOpen, node: n}, nil
		}
		if matched > colRows {
			return pwcRes{}, part.ErrCorrupt
		}
		if matched == 0 {
			return pwcRes{kind: pwcNone}, nil
		}
		if matched == partRows {
			return pwcRes{kind: pwcAll, rows: partRows}, nil
		}

		return pwcRes{kind: pwcExact, rows: matched, node: n}, nil

	case predNot:
		if len(n.args) != 1 {
			return pwcRes{kind: pwcOpen, node: n}, nil
		}
		child, err := evalPwcNode(n.args[0], pwc, colRows, partRows)
		if err != nil {
			return pwcRes{}, err
		}
		if !n.within {
			switch child.kind {
			case pwcNone:
				return pwcRes{kind: pwcAll, rows: partRows}, nil
			case pwcAll:
				return pwcRes{kind: pwcNone}, nil
			case pwcExact:
				node := n
				if child.narrowed {
					node = cloneNotPred(n, child.node)
				}

				return pwcRes{kind: pwcExact, rows: partRows - child.rows, node: node, narrowed: child.narrowed}, nil
			default:
				if child.narrowed {
					return pwcRes{kind: pwcOpen, node: cloneNotPred(n, child.node), narrowed: true}, nil
				}

				return pwcRes{kind: pwcOpen, node: n}, nil
			}
		}
		// Field negation (within): counts only present string rows where inner is false.
		if colRows == 0 {
			return pwcRes{kind: pwcNone}, nil
		}
		if child.kind == pwcOpen {
			if child.narrowed {
				return pwcRes{kind: pwcOpen, node: cloneNotPred(n, child.node), narrowed: true}, nil
			}

			return pwcRes{kind: pwcOpen, node: n}, nil
		}
		childRows := child.rows
		if child.kind == pwcNone {
			childRows = 0
		} else if child.kind == pwcAll {
			childRows = partRows
		}
		absentRows := partRows - colRows
		var presentMatches uint64
		if evalNodeAbsent(n.args[0]) {
			if childRows < absentRows {
				return pwcRes{}, part.ErrCorrupt
			}
			presentMatches = childRows - absentRows
		} else {
			presentMatches = childRows
		}
		if presentMatches > colRows {
			return pwcRes{}, part.ErrCorrupt
		}
		resRows := colRows - presentMatches
		if resRows == 0 {
			return pwcRes{kind: pwcNone}, nil
		}
		if resRows == partRows {
			return pwcRes{kind: pwcAll, rows: partRows}, nil
		}
		node := n
		narrowed := false
		if child.kind == pwcExact && child.narrowed {
			node = cloneNotPred(n, child.node)
			narrowed = true
		}

		return pwcRes{kind: pwcExact, rows: resRows, node: node, narrowed: narrowed}, nil

	case predOr:
		var stack [16]pwcRes
		surv := stack[:0]
		pruned := false
		anyNarrowed := false
		for _, a := range n.args {
			v, err := evalPwcNode(a, pwc, colRows, partRows)
			if err != nil {
				return pwcRes{}, err
			}
			switch v.kind {
			case pwcAll:
				return pwcRes{kind: pwcAll, rows: partRows}, nil
			case pwcNone:
				pruned = true

				continue
			}
			if isDuplicateExactWord(surv, v.node) {
				pruned = true

				continue
			}
			if v.narrowed {
				anyNarrowed = true
			}
			surv = append(surv, v)
		}

		return finishPwcOr(n, surv, pruned, anyNarrowed, colRows, partRows), nil

	case predAnd:
		var stack [16]pwcRes
		surv := stack[:0]
		pruned := false
		anyNarrowed := false
		for _, a := range n.args {
			v, err := evalPwcNode(a, pwc, colRows, partRows)
			if err != nil {
				return pwcRes{}, err
			}
			switch v.kind {
			case pwcNone:
				return pwcRes{kind: pwcNone}, nil
			case pwcAll:
				pruned = true

				continue
			}
			if isDuplicateExactWord(surv, v.node) {
				pruned = true

				continue
			}
			if v.narrowed {
				anyNarrowed = true
			}
			surv = append(surv, v)
		}

		return finishPwcAnd(n, surv, pruned, anyNarrowed, colRows, partRows), nil

	case predAtLeast:
		need := n.need
		var stack [16]pwcRes
		surv := stack[:0]
		pruned := false
		anyNarrowed := false
		for _, a := range n.args {
			v, err := evalPwcNode(a, pwc, colRows, partRows)
			if err != nil {
				return pwcRes{}, err
			}
			switch v.kind {
			case pwcAll:
				need--
				pruned = true

				continue
			case pwcNone:
				pruned = true

				continue
			}
			if v.narrowed {
				anyNarrowed = true
			}
			surv = append(surv, v)
		}
		if need <= 0 {
			return pwcRes{kind: pwcAll, rows: partRows}, nil
		}
		if len(surv) < need {
			return pwcRes{kind: pwcNone}, nil
		}
		if need == 1 && len(surv) == 1 {
			if surv[0].kind == pwcExact {
				return pwcRes{kind: pwcExact, rows: surv[0].rows, node: surv[0].node, narrowed: true}, nil
			}

			return pwcRes{kind: pwcOpen, node: surv[0].node, narrowed: true}, nil
		}
		if !pruned && !anyNarrowed {
			return pwcRes{kind: pwcOpen, node: n}, nil
		}
		if need == 1 {
			return finishPwcOr(n, surv, true, anyNarrowed, colRows, partRows), nil
		}
		if need == len(surv) {
			return finishPwcAnd(n, surv, true, anyNarrowed, colRows, partRows), nil
		}
		args := make([]*pred, len(surv))
		for i := range surv {
			args[i] = surv[i].node
		}
		cloned := *n
		cloned.need = need
		cloned.args = args

		return pwcRes{kind: pwcOpen, node: &cloned, narrowed: true}, nil

	default:
		return pwcRes{kind: pwcOpen, node: n}, nil
	}
}

func finishPwcOr(orig *pred, surv []pwcRes, pruned, anyNarrowed bool, colRows, partRows uint64) pwcRes {
	if len(surv) == 0 {
		return pwcRes{kind: pwcNone}
	}
	if len(surv) == 1 {
		if surv[0].kind == pwcExact {
			return pwcRes{kind: pwcExact, rows: surv[0].rows, node: surv[0].node, narrowed: true}
		}

		return pwcRes{kind: pwcOpen, node: surv[0].node, narrowed: true}
	}
	// If every surviving branch only matches present rows and one branch
	// matches all colRows present rows, their union is exactly colRows.
	colRowsIdx := -1
	allPresentOnly := true
	for i := range surv {
		if evalNodeAbsent(surv[i].node) {
			allPresentOnly = false

			break
		}
		if surv[i].kind == pwcExact && surv[i].rows == colRows {
			colRowsIdx = i
		}
	}
	if allPresentOnly && colRowsIdx >= 0 {
		if colRows == partRows {
			return pwcRes{kind: pwcAll, rows: partRows}
		}

		return pwcRes{kind: pwcExact, rows: colRows, node: surv[colRowsIdx].node, narrowed: true}
	}
	if !pruned && !anyNarrowed && orig.kind == predOr {
		return pwcRes{kind: pwcOpen, node: orig}
	}
	args := make([]*pred, len(surv))
	for i := range surv {
		args[i] = surv[i].node
	}
	out := &pred{
		kind: predOr,
		args: args,
	}

	return pwcRes{kind: pwcOpen, node: out, narrowed: true}
}

func finishPwcAnd(orig *pred, surv []pwcRes, pruned, anyNarrowed bool, colRows, partRows uint64) pwcRes {
	// Drop any branch proven true on all colRows present rows (and false on
	// absent rows) when another surviving sibling also requires presence.
	if len(surv) >= 2 {
		presentSiblings := 0
		for i := range surv {
			if !evalNodeAbsent(surv[i].node) {
				presentSiblings++
			}
		}
		if presentSiblings >= 2 {
			kept := surv[:0]
			for i := range surv {
				s := surv[i]
				if s.kind == pwcExact && s.rows == colRows && !evalNodeAbsent(s.node) && presentSiblings > 1 {
					presentSiblings--
					pruned = true

					continue
				}
				kept = append(kept, s)
			}
			surv = kept
		}
	}
	if len(surv) == 0 {
		return pwcRes{kind: pwcAll, rows: partRows}
	}
	if len(surv) == 1 {
		if surv[0].kind == pwcExact {
			return pwcRes{kind: pwcExact, rows: surv[0].rows, node: surv[0].node, narrowed: true}
		}

		return pwcRes{kind: pwcOpen, node: surv[0].node, narrowed: true}
	}
	if !pruned && !anyNarrowed && orig.kind == predAnd {
		return pwcRes{kind: pwcOpen, node: orig}
	}
	args := make([]*pred, len(surv))
	for i := range surv {
		args[i] = surv[i].node
	}
	out := &pred{
		kind: predAnd,
		args: args,
	}

	return pwcRes{kind: pwcOpen, node: out, narrowed: true}
}

func cloneNotPred(orig, inner *pred) *pred {
	c := *orig
	c.args = []*pred{inner}

	return &c
}

func isDuplicateExactWord(surv []pwcRes, cand *pred) bool {
	if cand == nil || cand.kind != predStr || !cand.exact || cand.lowerFallback != nil {
		return false
	}
	for i := range surv {
		prev := surv[i].node
		if prev != nil && prev.kind == predStr && prev.exact && prev.lowerFallback == nil &&
			string(prev.word) == string(cand.word) {
			return true
		}
	}

	return false
}

// narrowedScanOptions synthesizes single-path token-filter pushdown for a
// per-part narrowed boolean word predicate so countGroupWords probes only the
// surviving branches on that part.
func narrowedScanOptions(root *pred, pathName string) colstore.ScanOptions {
	var opts colstore.ScanOptions
	t, ok := predTokenTest(root, pathName)
	if !ok || t.Leaves() > maxTestLeaves {
		return opts
	}
	if len(t.Args) == 0 {
		opts.ColumnTokens = []colstore.ColumnTokens{t.Set}
	} else {
		opts.Either = []colstore.TokenTest{t}
	}

	return opts
}

func predTokenTest(p *pred, pathName string) (colstore.TokenTest, bool) {
	if p == nil {
		return colstore.TokenTest{}, false
	}
	switch p.kind {
	case predStr:
		set := colstore.ColumnTokens{
			Path:     pathName,
			Hashes:   p.tokens,
			Prefixes: p.prefixes,
			Ngrams:   p.ngrams,
			Chars:    p.chars,
		}
		hasSet := len(set.Hashes) > 0 || len(set.Prefixes) > 0 || len(set.Ngrams) > 0
		if branches := p.pat.Branches(); len(branches) >= 2 {
			orTest := colstore.TokenTest{Or: true, Args: make([]colstore.TokenTest, len(branches))}
			for i, br := range branches {
				orTest.Args[i] = colstore.TokenTest{Set: colstore.ColumnTokens{
					Path:     pathName,
					Hashes:   br.Hashes,
					Prefixes: br.Prefixes,
					Ngrams:   br.Ngrams,
					Chars:    br.Chars,
				}}
			}
			if len(orTest.Args) >= 2 && len(orTest.Args) <= maxTestLeaves {
				orTest.Args = collapseOrTokens(orTest.Args)
				if len(orTest.Args) == 1 {
					orTest = orTest.Args[0]
				}
			}
			if hasSet {
				return colstore.TokenTest{Args: []colstore.TokenTest{{Set: set}, orTest}}, true
			}

			return orTest, true
		}
		if !hasSet {
			return colstore.TokenTest{}, false
		}

		return colstore.TokenTest{Set: set}, true

	case predAnd, predOr, predAtLeast:
		need := 1
		if p.kind == predAtLeast {
			need = p.need
		}
		t := colstore.TokenTest{Or: p.kind != predAnd}
		for _, a := range p.args {
			at, ok := predTokenTest(a, pathName)
			switch {
			case !ok && t.Or:
				need--
			case !ok:
				continue
			case len(at.Args) != 0 && at.Or == t.Or && at.Need <= 1 && p.kind != predAtLeast:
				t.Args = append(t.Args, at.Args...)
			default:
				t.Args = append(t.Args, at)
			}
		}
		switch {
		case len(t.Args) == 0 || (t.Or && need < 1):
			return colstore.TokenTest{}, false
		case t.Or && need == 1 && len(t.Args) >= 2 && len(t.Args) <= maxTestLeaves:
			t.Args = collapseOrTokens(t.Args)
		}
		if len(t.Args) == 1 && (!t.Or || need == 1) {
			return t.Args[0], true
		}
		if t.Or {
			t.Need = need
		}

		return t, true

	default:
		return colstore.TokenTest{}, false
	}
}
