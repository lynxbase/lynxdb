package exec

import (
	"encoding/binary"
	"math"
)

type branchMemoKey struct {
	branch   int
	structID int
}

type regexGroupKey struct {
	branch      int
	srcStruct   int
	pattern     string
	emptyOnMiss bool
	irText      bool
}

type jsonGroupKey struct {
	branch    int
	srcStruct int
}

// optimizeScalars deduplicates pure scalar subexpressions across the query's
// scan-side trees, links narrowed conditional branches to top-level full-block
// caches, compacts slot/func indices, and bounds evalInt recursion depth.
func (q *query) optimizeScalars() {
	if q.slots == 0 || (q.slots == 1 && !q.hasExtract && !q.hasJSONExtract) {
		return
	}
	structIDs := make(map[string]int, q.slots*2)
	nextStructID := 0
	internKey := func(k []byte) int {
		if id, ok := structIDs[string(k)]; ok {
			return id
		}
		nextStructID++
		structIDs[string(k)] = nextStructID

		return nextStructID
	}

	nextBranch := 1
	byBranch := make(map[branchMemoKey]*sexpr, q.slots)
	topByStruct := make(map[int]*sexpr, q.slots)
	var nodeStruct map[*sexpr]int
	var nodeBranch map[*sexpr]int
	var srcStruct map[*sexpr]int
	if q.hasExtract || q.hasJSONExtract {
		nodeBranch = make(map[*sexpr]int, q.slots)
		srcStruct = make(map[*sexpr]int)
	}
	deduped := false
	branchHitTop := false
	var keyBuf []byte
	var childIDs []int

	var canonExpr func(s *sexpr, branch int) (*sexpr, int, bool)
	canonExpr = func(s *sexpr, branch int) (*sexpr, int, bool) {
		if s == nil {
			return nil, 0, true
		}
		switch s.op {
		case opPlace:
			return s, 0, false
		case OpColumn:
			keyBuf = append(keyBuf[:0], byte(OpColumn), byte(s.kind), s.kinds)
			keyBuf = binary.AppendUvarint(keyBuf, uint64(s.path))
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(s.members)))

			return s, internKey(keyBuf), true
		case OpStreamCol:
			keyBuf = append(keyBuf[:0], byte(OpStreamCol), s.kinds)
			keyBuf = binary.AppendVarint(keyBuf, int64(s.streamCol))

			return s, internKey(keyBuf), true
		case OpLiteral:
			keyBuf = append(keyBuf[:0], byte(OpLiteral), byte(s.lit.Kind), byte(btoi(s.lit.Bool)))
			keyBuf = binary.LittleEndian.AppendUint64(keyBuf, uint64(s.lit.Int))
			keyBuf = binary.LittleEndian.AppendUint64(keyBuf, math.Float64bits(s.lit.Float))
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(s.lit.Bytes)))
			keyBuf = append(keyBuf, s.lit.Bytes...)

			return s, internKey(keyBuf), true
		}

		base := len(childIDs)
		pure := s.op != OpFunc || s.name != ""
		for i, a := range s.args {
			cb := branch
			switch s.op {
			case OpIf, OpCase, OpCoalesce:
				if i > 0 {
					cb = nextBranch
					nextBranch++
				}
			}
			ca, cid, cpure := canonExpr(a, cb)
			s.args[i] = ca
			childIDs = append(childIDs, cid)
			pure = pure && cpure
		}
		cids := childIDs[base:]
		defer func() { childIDs = childIDs[:base] }()

		if !pure {
			return s, 0, false
		}

		keyBuf = append(keyBuf[:0], byte(s.op))
		switch s.op {
		case OpFunc:
			keyBuf = append(keyBuf, byte(btoi(s.strict)), s.kinds)
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(s.name)))
			keyBuf = append(keyBuf, s.name...)
		case OpMatch:
			patKey := s.pat.AppendKey(nil)
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(patKey)))
			keyBuf = append(keyBuf, patKey...)
		case OpExtract:
			keyBuf = append(keyBuf, byte(btoi(s.emptyOnMiss)), byte(btoi(s.irText)))
			keyBuf = binary.AppendVarint(keyBuf, int64(s.group))
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(s.regex.Pattern)))
			keyBuf = append(keyBuf, s.regex.Pattern...)
		case OpRegexpReplace:
			keyBuf = append(keyBuf, byte(btoi(s.replace.FirstOnly)))
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(s.replace.Pattern)))
			keyBuf = append(keyBuf, s.replace.Pattern...)
			tmpl := s.replacer.Template()
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(tmpl)))
			keyBuf = append(keyBuf, tmpl...)
		case OpJSONExtract:
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(s.json.Key)))
			keyBuf = append(keyBuf, s.json.Key...)
		case OpLookup:
			keyBuf = append(keyBuf, byte(btoi(s.lookupField)))
			keyBuf = binary.LittleEndian.AppendUint64(keyBuf, s.lookup.id)
			keyBuf = binary.AppendVarint(keyBuf, int64(s.lookupCol))
		case opShredJSON:
			keyBuf = binary.AppendVarint(keyBuf, int64(s.shred.target))
			keyBuf = binary.AppendVarint(keyBuf, int64(s.shred.restPath))
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(s.shred.targetKey)))
			keyBuf = append(keyBuf, s.shred.targetKey...)
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(s.json.Key)))
			keyBuf = append(keyBuf, s.json.Key...)
		}
		keyBuf = binary.AppendUvarint(keyBuf, uint64(len(cids)))
		for _, cid := range cids {
			keyBuf = binary.AppendUvarint(keyBuf, uint64(cid))
		}
		sid := internKey(keyBuf)
		bk := branchMemoKey{branch: branch, structID: sid}
		if prev, ok := byBranch[bk]; ok {
			deduped = true

			return prev, sid, true
		}
		byBranch[bk] = s
		if branch == 0 {
			topByStruct[sid] = s
		} else {
			if nodeStruct == nil {
				nodeStruct = make(map[*sexpr]int, q.slots)
			}
			if nodeBranch == nil {
				nodeBranch = make(map[*sexpr]int, q.slots)
			}
			nodeStruct[s] = sid
			nodeBranch[s] = branch
			if topByStruct[sid] != nil {
				branchHitTop = true
			}
		}
		if s.op == OpExtract || s.op == OpJSONExtract {
			nodeBranch[s] = branch
			srcStruct[s] = cids[0]
		}

		return s, sid, true
	}

	var canonPred func(p *pred, branch int)
	canonPred = func(p *pred, branch int) {
		if p == nil {
			return
		}
		switch p.kind {
		case predAnd, predOr, predNot, predAtLeast:
			for _, a := range p.args {
				canonPred(a, branch)
			}
		case predStr:
			if p.lowerFallback != nil {
				cb := nextBranch
				nextBranch++
				canonPred(p.lowerFallback, cb)
			}
		case predInts:
			p.left, _, _ = canonExpr(p.left, branch)
			p.right, _, _ = canonExpr(p.right, branch)
		case predExpr:
			p.left, _, _ = canonExpr(p.left, branch)
		}
	}

	canonPred(q.filter, 0)
	if q.ordered != nil {
		canonPred(q.ordered.residual, 0)
	}
	postBranch := 0
	if q.stream != nil {
		for i, k := range q.stream.keys {
			q.stream.keys[i], _, _ = canonExpr(k, 0)
		}
		for i := range q.stream.args {
			q.stream.args[i].expr, _, _ = canonExpr(q.stream.args[i].expr, 0)
		}
		if q.stream.postFilter != nil {
			q.stream.postFilter, _, _ = canonExpr(q.stream.postFilter, 0)
			postBranch = nextBranch
			nextBranch++
		}
	}
	if q.agg != nil {
		for i, k := range q.agg.keys {
			q.agg.keys[i], _, _ = canonExpr(k, postBranch)
		}
		for i := range q.agg.args {
			q.agg.args[i].expr, _, _ = canonExpr(q.agg.args[i].expr, postBranch)
		}
		for i := range q.agg.orders {
			q.agg.orders[i].expr, _, _ = canonExpr(q.agg.orders[i].expr, postBranch)
		}
	}
	rowBranch := postBranch
	if q.dedup != nil {
		// Dedup keys run during the scan while rowExprs run only on winning
		// rows in finishDedup, so keep them in separate branches.
		rowBranch = nextBranch
		nextBranch++
		for i, k := range q.dedup.keys {
			q.dedup.keys[i], _, _ = canonExpr(k, 0)
		}
	}
	for i, e := range q.rowExprs {
		q.rowExprs[i], _, _ = canonExpr(e, rowBranch)
	}
	if !branchHitTop && len(nodeStruct) > 0 {
		for s, sid := range nodeStruct {
			if top := topByStruct[sid]; top != nil && top != s {
				branchHitTop = true

				break
			}
		}
	}
	if !deduped && !q.hasExtract && !q.hasJSONExtract && !branchHitTop {
		return
	}

	// Pass 2: count DAG edges, link narrowed-branch nodes to top-level caches,
	// compact slot/func indices, coalesce OpExtract/OpJSONExtract siblings,
	// and ensure q.depth covers every shared evalInt subtree at every call site.
	visited := make(map[*sexpr]bool, len(byBranch))
	newSlots, newFuncs := 0, 0
	var regexGroupIdx map[regexGroupKey]int
	if q.hasExtract {
		regexGroupIdx = make(map[regexGroupKey]int)
	}
	var jsonGroupIdx map[jsonGroupKey]int
	if q.hasJSONExtract {
		jsonGroupIdx = make(map[jsonGroupKey]int)
	}
	var visitExpr func(s *sexpr, depth int)
	visitExpr = func(s *sexpr, depth int) {
		if s == nil {
			return
		}
		s.refs++
		if visited[s] {
			q.deeper(depth + s.height)

			return
		}
		visited[s] = true
		maxHeight := 0
		for i, a := range s.args {
			visitExpr(a, depth+1+i)
			if h := 1 + i + a.height; h > maxHeight {
				maxHeight = h
			}
		}
		s.height = maxHeight
		q.deeper(depth + s.height)
		if s.op != opPlace && (s.op != OpColumn || len(s.members) > 0) {
			s.slot = newSlots
			newSlots++
		}
		if s.op == OpFunc {
			s.fn = newFuncs
			newFuncs++
		}
		if s.op == OpExtract {
			if srcID, ok := srcStruct[s]; ok {
				gk := regexGroupKey{
					branch:      nodeBranch[s],
					srcStruct:   srcID,
					pattern:     s.regex.Pattern,
					emptyOnMiss: s.emptyOnMiss,
					irText:      s.irText,
				}
				gid, exists := regexGroupIdx[gk]
				if !exists {
					gid = len(q.regexGroups)
					q.regexGroups = append(q.regexGroups, regexGroup{
						src:         s.args[0],
						spec:        s.regex,
						prog:        s.regexProg,
						emptyOnMiss: s.emptyOnMiss,
						irText:      s.irText,
					})
					regexGroupIdx[gk] = gid
				}
				g := &q.regexGroups[gid]
				outIdx := -1
				for i, out := range g.outputs {
					if out.group == s.group {
						outIdx = i

						break
					}
				}
				if outIdx < 0 {
					outIdx = len(g.outputs)
					g.outputs = append(g.outputs, regexGroupOut{group: s.group, slot: s.slot})
					if need := 2 * (s.group + 1); need > g.maxCap {
						g.maxCap = need
					}
				}
				s.extractGroup, s.extractOut = gid, outIdx
			} else {
				gid := len(q.regexGroups)
				q.regexGroups = append(q.regexGroups, regexGroup{
					src:         s.args[0],
					spec:        s.regex,
					prog:        s.regexProg,
					emptyOnMiss: s.emptyOnMiss,
					irText:      s.irText,
					maxCap:      2 * (s.group + 1),
					outputs:     []regexGroupOut{{group: s.group, slot: s.slot}},
				})
				s.extractGroup, s.extractOut = gid, 0
			}
		}
		if s.op == OpJSONExtract {
			if srcID, ok := srcStruct[s]; ok {
				gk := jsonGroupKey{branch: nodeBranch[s], srcStruct: srcID}
				gid, exists := jsonGroupIdx[gk]
				if !exists {
					gid = len(q.jsonGroups)
					q.jsonGroups = append(q.jsonGroups, jsonGroup{src: s.args[0]})
					jsonGroupIdx[gk] = gid
				}
				g := &q.jsonGroups[gid]
				outIdx := -1
				for i, out := range g.outputs {
					if out.spec.Key == s.json.Key {
						outIdx = i

						break
					}
				}
				if outIdx < 0 {
					outIdx = len(g.outputs)
					g.outputs = append(g.outputs, jsonGroupOut{spec: s.json, slot: s.slot})
				}
				s.jsonGroup, s.jsonOut = gid, outIdx
			} else {
				gid := len(q.jsonGroups)
				q.jsonGroups = append(q.jsonGroups, jsonGroup{
					src:     s.args[0],
					outputs: []jsonGroupOut{{spec: s.json, slot: s.slot}},
				})
				s.jsonGroup, s.jsonOut = gid, 0
			}
		}
		if br, ok := nodeBranch[s]; ok && br > 0 && (q.dedup == nil || br != rowBranch) {
			if top := topByStruct[nodeStruct[s]]; top != nil && top != s {
				s.parentMemo = top
				if top.op != OpExtract && top.op != OpJSONExtract {
					top.memoize = true
				}
			}
		}
	}

	var visitPred func(p *pred, depth int)
	visitPred = func(p *pred, depth int) {
		if p == nil {
			return
		}
		switch p.kind {
		case predAnd, predOr, predAtLeast:
			for _, a := range p.args {
				visitPred(a, depth+1)
			}
		case predNot:
			for _, a := range p.args {
				visitPred(a, depth)
			}
		case predStr:
			if p.lowerFallback != nil {
				visitPred(p.lowerFallback, depth)
			}
		case predInts:
			visitExpr(p.left, depth+1)
			visitExpr(p.right, depth+2)
		case predExpr:
			visitExpr(p.left, depth+1)
		}
	}

	visitPred(q.filter, 0)
	if q.ordered != nil {
		visitPred(q.ordered.residual, 0)
	}
	if q.stream != nil {
		for _, k := range q.stream.keys {
			visitExpr(k, 0)
		}
		for i := range q.stream.args {
			visitExpr(q.stream.args[i].expr, 0)
		}
		if q.stream.postFilter != nil {
			visitExpr(q.stream.postFilter, 0)
		}
	}
	if q.agg != nil {
		for _, k := range q.agg.keys {
			visitExpr(k, 0)
		}
		for i := range q.agg.args {
			visitExpr(q.agg.args[i].expr, 0)
		}
		for i := range q.agg.orders {
			visitExpr(q.agg.orders[i].expr, 0)
		}
	}
	for _, e := range q.rowExprs {
		visitExpr(e, 0)
	}
	if q.dedup != nil {
		for _, k := range q.dedup.keys {
			visitExpr(k, 0)
		}
	}

	for s := range visited {
		if s.refs > 1 && s.op != OpColumn && s.op != OpStreamCol && s.op != OpLiteral && s.op != opPlace && s.op != OpExtract && s.op != OpJSONExtract {
			s.memoize = true
		}
	}
	for i := range q.jsonGroups {
		g := &q.jsonGroups[i]
		specs := make([]*JSONSpec, len(g.outputs))
		allInvalid := true
		for oi, out := range g.outputs {
			specs[oi] = out.spec
			if out.spec != nil && !out.spec.Invalid {
				allInvalid = false
			}
		}
		g.allInvalid = allInvalid
		if !allInvalid {
			g.trie = compileJSONTrie(specs)
		}
	}
	q.slots = newSlots
	q.funcs = newFuncs
}
