package exec

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/lynxbase/lynxdb/pkg/colstore/regex"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Row gives an expression that is computed for one row at a time the values
// of the row's fields.
type Row interface {
	// Field returns the value at path: the zero Value where the row holds
	// none, and a Value of vec.KindNull where it holds a null.
	Field(path string) Value
	// Values calls fn with the value of every field of the row until fn
	// returns false.
	Values(fn func(Value) bool)
}

// RowExpr computes an expression for one row at a time with the semantics
// that the executor gives it over blocks: what the scalar functions give
// row by row, and for a condition, what a filter of a scan keeps. It is not
// safe for concurrent use.
type RowExpr struct {
	root *rowNode
	gen  uint64
}

// rowNode is a node of an expression with the memory of its function.
type rowNode struct {
	e    *Expr
	args []*rowNode
	vals []Value
	buf  []byte
	fn   Func
	// number and numbered say what number a free-text word of digits
	// spells, which the numbers of a row match as well.
	number   int64
	numbered bool
	// refs counts incoming DAG edges; shared nodes cache one Value per row.
	refs   int
	gen    uint64
	cached Value
	// reMatch shares one regex match per row across sibling OpExtract nodes;
	// reProg, replacer, and reState serve OpExtract and OpRegexpReplace nodes.
	reMatch  *rowRegexMatch
	reProg   *regex.Program
	replacer *regex.Replacer
	reState  regex.State
	// jsonGrp shares one JSON/variant scan per row across sibling OpJSONExtract nodes.
	jsonGrp *rowJSONGroup
	jsonOut int
	jsonEv  *JSONEvaluator
}

type rowJSONGroup struct {
	src     *rowNode
	specs   []*JSONSpec
	trie    *jsonTrie
	scratch jsonScratch
	gen     uint64
	ok      bool
	vals    []Value
}

func (g *rowJSONGroup) eval(row Row, gen uint64) ([]Value, bool) {
	if g.gen == gen {
		return g.vals, g.ok
	}
	g.gen = gen
	if g.trie == nil {
		g.trie = compileJSONTrie(g.specs)
	}
	v := g.src.value(row, gen)
	switch v.Kind {
	case vec.KindString:
		g.vals, g.ok = g.scratch.scanJSONPaths(v.Bytes, g.trie)
	case vec.KindVariant:
		g.vals, g.ok = g.scratch.scanVariantPaths(v.Bytes, g.trie)
	default:
		g.vals, g.ok = nil, false
	}

	return g.vals, g.ok
}

type rowRegexMatch struct {
	src     *rowNode
	spec    *RegexSpec
	prog    *regex.Program
	irText  bool
	gen     uint64
	text    []byte
	buf     []byte
	match   []int
	reState regex.State
}

func (m *rowRegexMatch) eval(row Row, gen uint64) ([]byte, []int) {
	if m.gen == gen {
		return m.text, m.match
	}
	m.gen = gen
	text, buf, ok := appendCanonicalText(m.src.value(row, gen), m.buf[:0], m.irText)
	m.buf = buf
	if !ok || len(text) < m.prog.MinInputLen() {
		m.text, m.match = nil, nil

		return nil, nil
	}
	if m.spec != nil && m.spec.onCall != nil {
		m.spec.onCall()
	}
	m.text = text
	m.match = m.prog.FindSubmatch(text, &m.reState)

	return m.text, m.match
}

// NewRowExpr prepares e for rows, deduplicating pure repeated subexpressions
// so each computes at most once per row.
func NewRowExpr(e *Expr) *RowExpr {
	memo := map[string]*rowNode{}
	reMatches := map[string]*rowRegexMatch{}
	jsonGroups := map[int]*rowJSONGroup{}
	structIDs := map[string]int{}
	nextID := 0
	intern := func(k []byte) int {
		if id, ok := structIDs[string(k)]; ok {
			return id
		}
		nextID++
		structIDs[string(k)] = nextID

		return nextID
	}
	var keyBuf []byte
	var childIDs []int

	var build func(e *Expr) (*rowNode, int, bool)
	build = func(e *Expr) (*rowNode, int, bool) {
		switch e.Op {
		case OpColumn:
			keyBuf = append(keyBuf[:0], byte(OpColumn), byte(e.Kind))
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(e.Path)))
			keyBuf = append(keyBuf, e.Path...)

			return &rowNode{e: e}, intern(keyBuf), true
		case OpLiteral:
			keyBuf = append(keyBuf[:0], byte(OpLiteral), byte(e.Value.Kind), byte(btoi(e.Value.Bool)))
			keyBuf = binary.LittleEndian.AppendUint64(keyBuf, uint64(e.Value.Int))
			keyBuf = binary.LittleEndian.AppendUint64(keyBuf, math.Float64bits(e.Value.Float))
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(e.Value.Bytes)))
			keyBuf = append(keyBuf, e.Value.Bytes...)

			return &rowNode{e: e}, intern(keyBuf), true
		}

		base := len(childIDs)
		args := make([]*rowNode, len(e.Args))
		pure := (e.Op != OpFunc || e.Name != "") && e.Op != OpIn && e.Op != OpInNum && e.Op != OpInSet && e.Op != OpLookup
		for i, a := range e.Args {
			cn, cid, cpure := build(a)
			args[i] = cn
			childIDs = append(childIDs, cid)
			pure = pure && cpure
		}
		cids := childIDs[base:]
		defer func() { childIDs = childIDs[:base] }()

		var key string
		var sid int
		if pure {
			keyBuf = append(keyBuf[:0], byte(e.Op))
			switch e.Op {
			case OpFunc:
				keyBuf = append(keyBuf, byte(btoi(e.Strict)), byte(e.Kind))
				keyBuf = binary.AppendUvarint(keyBuf, uint64(len(e.Name)))
				keyBuf = append(keyBuf, e.Name...)
			case OpMatch, OpMatchAny:
				patKey := e.Pattern.AppendKey(nil)
				keyBuf = binary.AppendUvarint(keyBuf, uint64(len(patKey)))
				keyBuf = append(keyBuf, patKey...)
			case OpAtLeast:
				keyBuf = binary.LittleEndian.AppendUint64(keyBuf, uint64(e.Value.Int))
			case OpExtract:
				keyBuf = append(keyBuf, byte(btoi(e.EmptyOnMiss)), byte(btoi(e.IRText)))
				keyBuf = binary.AppendVarint(keyBuf, int64(e.Group))
				keyBuf = binary.AppendUvarint(keyBuf, uint64(len(e.Regex.Pattern)))
				keyBuf = append(keyBuf, e.Regex.Pattern...)
			case OpRegexpReplace:
				tmpl := regex.ReplacementTemplate(e.Replace.Replacement)
				if e.Replace.Replacer != nil {
					tmpl = e.Replace.Replacer.Template()
				}
				keyBuf = append(keyBuf, byte(btoi(e.Replace.FirstOnly)))
				keyBuf = binary.AppendUvarint(keyBuf, uint64(len(e.Replace.Pattern)))
				keyBuf = append(keyBuf, e.Replace.Pattern...)
				keyBuf = binary.AppendUvarint(keyBuf, uint64(len(tmpl)))
				keyBuf = append(keyBuf, tmpl...)
			case OpJSONExtract:
				keyBuf = binary.AppendUvarint(keyBuf, uint64(len(e.JSON.Key)))
				keyBuf = append(keyBuf, e.JSON.Key...)
			}
			keyBuf = binary.AppendUvarint(keyBuf, uint64(len(cids)))
			for _, cid := range cids {
				keyBuf = binary.AppendUvarint(keyBuf, uint64(cid))
			}
			key = string(keyBuf)
			sid = intern(keyBuf)
			if prev, ok := memo[key]; ok {
				return prev, sid, true
			}
		}

		n := &rowNode{e: e, args: args, vals: make([]Value, len(e.Args))}
		switch e.Op {
		case OpFunc:
			n.fn = e.NewFunc()
		case OpMatchAny:
			n.number, n.numbered = e.Pattern.Number()
		case OpExtract:
			prog, _ := ensureRegexProg(e.Regex)
			n.reProg = prog
			if pure && prog != nil {
				var gk []byte
				gk = append(gk, byte(btoi(e.IRText)))
				gk = binary.AppendUvarint(gk, uint64(cids[0]))
				gk = binary.AppendUvarint(gk, uint64(len(e.Regex.Pattern)))
				gk = append(gk, e.Regex.Pattern...)
				rm, ok := reMatches[string(gk)]
				if !ok {
					rm = &rowRegexMatch{src: args[0], spec: e.Regex, prog: prog, irText: e.IRText}
					reMatches[string(gk)] = rm
				}
				n.reMatch = rm
			}
		case OpRegexpReplace:
			rc, _ := ensureReplacer(e.Replace)
			n.replacer = rc
		case OpJSONExtract:
			if pure {
				jg, ok := jsonGroups[cids[0]]
				if !ok {
					jg = &rowJSONGroup{src: args[0]}
					jsonGroups[cids[0]] = jg
				}
				n.jsonOut = len(jg.specs)
				jg.specs = append(jg.specs, e.JSON)
				n.jsonGrp = jg
			} else {
				n.jsonEv = &JSONEvaluator{}
			}
		}
		if pure {
			memo[key] = n
		}

		return n, sid, pure
	}

	root, _, _ := build(e)
	visited := map[*rowNode]bool{}
	var countRefs func(n *rowNode)
	countRefs = func(n *rowNode) {
		if n == nil {
			return
		}
		n.refs++
		if visited[n] {
			return
		}
		visited[n] = true
		for _, a := range n.args {
			countRefs(a)
		}
	}
	countRefs(root)

	return &RowExpr{root: root}
}

// Value returns what the expression computes for row: the zero Value where
// it reads a field the row does not hold, and a Value of vec.KindNull where
// it gives no value. The bytes of the value stay valid until the next call.
func (x *RowExpr) Value(row Row) Value {
	x.gen++

	return x.root.value(row, x.gen)
}

// True reports whether row passes the expression as a filter: And, Or and
// Not are two-valued there, and anything else passes where it is true.
func (x *RowExpr) True(row Row) bool {
	x.gen++

	return x.root.test(row, x.gen)
}

func (n *rowNode) test(row Row, gen uint64) bool {
	switch n.e.Op {
	case OpAnd:
		for _, a := range n.args {
			if !a.test(row, gen) {
				return false
			}
		}

		return true
	case OpOr:
		for _, a := range n.args {
			if a.test(row, gen) {
				return true
			}
		}

		return false
	case OpNot:
		return !n.args[0].test(row, gen)
	case OpAtLeast:
		need := n.e.Value.Int
		for _, a := range n.args {
			if need <= 0 {
				break
			}
			if a.test(row, gen) {
				need--
			}
		}

		return need <= 0
	}
	v := n.value(row, gen)

	return v.Kind == vec.KindBool && v.Bool
}

func (n *rowNode) value(row Row, gen uint64) Value {
	e := n.e
	switch e.Op {
	case OpColumn:
		v := row.Field(e.Path)
		if e.Kind != KindAny && v.Kind != e.Kind {
			return Value{}
		}

		return v
	case OpLiteral:
		if e.Value.IsNull() {
			return Value{Kind: vec.KindNull}
		}

		return e.Value
	}
	if n.refs > 1 && n.gen == gen {
		return n.cached
	}
	var v Value
	switch e.Op {
	case OpMatchAny:
		v = boolValue(n.matchAny(row))
	case OpAtLeast:
		v = boolValue(n.test(row, gen))
	case OpIn:
		arg := n.args[0].value(row, gen)
		if arg.Kind != vec.KindString {
			v = Value{Kind: vec.KindNull}
		} else {
			_, found := e.Set[string(arg.Bytes)]
			v = boolValue(found)
		}
	case OpInNum:
		arg := n.args[0].value(row, gen)
		switch arg.Kind {
		case vec.KindInt:
			v = boolValue(e.Nums.HasInt(arg.Int) != e.Not)
		case vec.KindFloat:
			if arg.Float != arg.Float {
				v = Value{Kind: vec.KindNull}
			} else {
				v = boolValue(e.Nums.HasFloat(arg.Float) != e.Not)
			}
		default:
			v = Value{Kind: vec.KindNull}
		}
	case OpLookup:
		for i, a := range n.args {
			n.vals[i] = a.value(row, gen)
		}
		v, n.buf = e.Lookup.EvalValueField(e.LookupCol, n.vals, e.LookupField, n.buf[:0])
	case OpInSet:
		arg := n.args[0].value(row, gen)
		if arg.Kind != vec.KindString {
			v = Value{Kind: vec.KindNull}
		} else {
			v = boolValue(e.ValueSet.ContainsBytes(arg.Bytes) != e.Not)
		}
	case OpExtract:
		if n.reMatch != nil {
			text, m := n.reMatch.eval(row, gen)
			if m == nil {
				if e.EmptyOnMiss {
					v = Value{Kind: vec.KindString}
				} else {
					v = Value{Kind: vec.KindNull}
				}
			} else {
				gi := e.Group * 2
				if gi+1 >= len(m) || m[gi] < 0 {
					v = Value{Kind: vec.KindString}
				} else {
					n.buf = append(n.buf[:0], text[m[gi]:m[gi+1]]...)
					v = Value{Kind: vec.KindString, Bytes: n.buf}
				}
			}
		} else {
			arg := n.args[0].value(row, gen)
			v, n.buf = evalExtractValue(e.Regex, n.reProg, e.Group, e.EmptyOnMiss, e.IRText, arg, n.buf[:0], &n.reState)
		}
	case OpRegexpReplace:
		arg := n.args[0].value(row, gen)
		v, n.buf = evalReplaceValue(e.Replace, n.replacer, arg, n.buf[:0], &n.reState)
	case OpJSONExtract:
		if n.jsonGrp != nil {
			vals, ok := n.jsonGrp.eval(row, gen)
			if !ok || n.jsonOut >= len(vals) || vals[n.jsonOut].Kind == KindAny {
				if e.JSON.AsVariant {
					v = Value{}
				} else {
					v = Value{Kind: vec.KindNull}
				}
			} else {
				v = vals[n.jsonOut]
				if v.Kind == vec.KindString || v.Kind == vec.KindVariant {
					n.buf = append(n.buf[:0], v.Bytes...)
					v.Bytes = n.buf
				}
			}
		} else {
			arg := n.args[0].value(row, gen)
			v, n.buf = n.jsonEv.EvalSpec(e.JSON, arg, n.buf[:0])
		}
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		a := n.args[0].value(row, gen)
		b := n.args[1].value(row, gen)
		if a.Kind == vec.KindInt && b.Kind == vec.KindInt {
			v = boolValue(holds(e.Op, order(a.Int, b.Int)))
		} else if a.Kind == vec.KindString && b.Kind == vec.KindString {
			v = boolValue(holds(e.Op, bytes.Compare(a.Bytes, b.Bytes)))
		} else if c, ok := compareScalar(a, b); ok {
			v = boolValue(holds(e.Op, c))
		} else {
			v = Value{Kind: vec.KindNull}
		}
	case OpNeg:
		a := n.args[0].value(row, gen)
		switch a.Kind {
		case vec.KindInt:
			v = Value{Kind: vec.KindInt, Int: -a.Int}
		case vec.KindFloat:
			v = Value{Kind: vec.KindFloat, Float: -a.Float}
		default:
			if num, ok := numeric(a); ok {
				if num.Kind == vec.KindInt {
					v = Value{Kind: vec.KindInt, Int: -num.Int}
				} else {
					v = Value{Kind: vec.KindFloat, Float: -num.Float}
				}
			} else {
				v = Value{Kind: vec.KindNull}
			}
		}
	case OpAdd, OpSub, OpMul:
		a := n.args[0].value(row, gen)
		b := n.args[1].value(row, gen)
		if a.Kind == vec.KindInt && b.Kind == vec.KindInt {
			switch e.Op {
			case OpAdd:
				v = Value{Kind: vec.KindInt, Int: a.Int + b.Int}
			case OpSub:
				v = Value{Kind: vec.KindInt, Int: a.Int - b.Int}
			default:
				v = Value{Kind: vec.KindInt, Int: a.Int * b.Int}
			}
		} else if a.Kind == vec.KindFloat && b.Kind == vec.KindFloat {
			switch e.Op {
			case OpAdd:
				v = Value{Kind: vec.KindFloat, Float: a.Float + b.Float}
			case OpSub:
				v = Value{Kind: vec.KindFloat, Float: a.Float - b.Float}
			default:
				v = Value{Kind: vec.KindFloat, Float: a.Float * b.Float}
			}
		} else if e.Op == OpAdd && a.Kind == vec.KindString && b.Kind == vec.KindString {
			n.buf = append(append(n.buf[:0], a.Bytes...), b.Bytes...)
			v = Value{Kind: vec.KindString, Bytes: n.buf}
		} else {
			v = arith(e.Op, a, b)
			if v.Kind == KindAny {
				v.Kind = vec.KindNull
			}
		}
	case OpDiv, OpMod:
		a := n.args[0].value(row, gen)
		b := n.args[1].value(row, gen)
		v = arith(e.Op, a, b)
		if v.Kind == KindAny {
			v.Kind = vec.KindNull
		}
	case OpAnd, OpOr:
		settles, unknown := e.Op == OpOr, false
		settled := false
		for _, a := range n.args {
			switch is, known := truth(a.value(row, gen)); {
			case !known:
				unknown = true
			case is == settles:
				v = boolValue(settles)
				settled = true
			}
			if settled {
				break
			}
		}
		if !settled {
			if unknown {
				v = Value{Kind: vec.KindNull}
			} else {
				v = boolValue(!settles)
			}
		}
	case OpNot:
		if is, known := truth(n.args[0].value(row, gen)); known {
			v = boolValue(!is)
		} else {
			v = Value{Kind: vec.KindNull}
		}
	case OpIsNull:
		v = boolValue(n.args[0].value(row, gen).Kind == vec.KindNull)
	case OpIsMissing:
		v = boolValue(n.args[0].value(row, gen).Kind == KindAny)
	case OpIf:
		switch is, known := truth(n.args[0].value(row, gen)); {
		case !known:
			v = Value{Kind: vec.KindNull}
		case is:
			v = n.args[1].value(row, gen)
			if v.Kind == KindAny {
				v.Kind = vec.KindNull
			}
		default:
			v = n.args[2].value(row, gen)
			if v.Kind == KindAny {
				v.Kind = vec.KindNull
			}
		}
	case OpCase:
		matched := false
		for i := 0; i+1 < len(n.args); i += 2 {
			if is, known := truth(n.args[i].value(row, gen)); known && is {
				v = n.args[i+1].value(row, gen)
				matched = true
				break
			}
		}
		if !matched && len(n.args)%2 == 1 {
			v = n.args[len(n.args)-1].value(row, gen)
			matched = true
		}
		if !matched || v.Kind == KindAny {
			v = Value{Kind: vec.KindNull}
		}
	case OpCoalesce:
		v = Value{Kind: vec.KindNull}
		for _, a := range n.args {
			cand := a.value(row, gen)
			if !cand.IsNull() {
				v = cand
				break
			}
		}
	case OpMatch:
		a := n.args[0].value(row, gen)
		if a.Kind == vec.KindString {
			v = boolValue(e.Pattern.Match(a.Bytes))
		} else {
			v = Value{Kind: vec.KindNull}
		}
	default:
		for i, a := range n.args {
			n.vals[i] = a.value(row, gen)
		}
		if e.Op == OpFunc {
			v, n.buf = n.fn(n.vals, n.buf[:0])
		} else {
			v, n.buf = scalarValue(e.Op, &e.Pattern, n.vals, n.buf[:0])
		}
		// What a function computes is a null where it has no value.
		if v.Kind == KindAny {
			v.Kind = vec.KindNull
		}
	}
	if n.refs > 1 {
		n.gen, n.cached = gen, v
	}

	return v
}

// matchAny reports whether a string of the row, also one inside an array or
// an object, holds the pattern, or for a word of digits, whether a number of
// the row is that number or has it as its whole part.
func (n *rowNode) matchAny(row Row) bool {
	pat, hit := &n.e.Pattern, false
	row.Values(func(v Value) bool {
		switch v.Kind {
		case vec.KindString:
			hit = pat.Match(v.Bytes)
		case vec.KindVariant:
			variant.ForEachString(v.Bytes, func(s []byte) { hit = hit || pat.Match(s) })
		case vec.KindInt:
			hit = n.numbered && (v.Int == n.number || v.Int == -n.number)
		case vec.KindFloat:
			hit = n.numbered && math.Trunc(math.Abs(v.Float)) == float64(n.number)
		}

		return !hit
	})

	return hit
}

// Compare orders two values as a sort of the executor does: in the order
// of compareValues, reversed with desc, and nulls last, or first with
// nullsFirst, in either direction.
func Compare(a, b Value, desc, nullsFirst bool) int {
	return compareOrdered(a, b, orderSpec{desc: desc, nullsFirst: nullsFirst})
}

// CompareLexical orders two values like Compare, except string values compare
// purely by byte order without parsing numeric text as numbers.
func CompareLexical(a, b Value, desc, nullsFirst bool) int {
	return compareOrdered(a, b, orderSpec{desc: desc, nullsFirst: nullsFirst, lexical: true})
}

// AppendKey appends v as one part of a key whose values are equal exactly
// where they form one group: a number is one key whether it is an integer
// or a float, a string and a number are two, and a null and a missing value
// are one.
func AppendKey(dst []byte, v Value) []byte {
	switch v.Kind {
	case vec.KindBool:
		return appendKeyBool(dst, v.Bool)
	case vec.KindInt:
		return appendKeyInt(dst, v.Int)
	case vec.KindFloat:
		return appendKeyFloat(dst, v.Float)
	case vec.KindString, vec.KindVariant:
		return appendKeyBytes(dst, bytesTag(v.Kind), v.Bytes, false)
	}

	return append(dst, tagNull)
}

// KeyValue returns the value that a key of AppendKey holds at its start and
// the rest of the key; the bytes of the value alias the key.
func KeyValue(key []byte) (Value, []byte) {
	tag := key[0]
	key = key[1:]
	switch tag {
	case tagFalse, tagTrue:
		return Value{Kind: vec.KindBool, Bool: tag == tagTrue}, key
	case tagInt:
		return Value{Kind: vec.KindInt, Int: int64(binary.LittleEndian.Uint64(key))}, key[8:]
	case tagFloat:
		return Value{Kind: vec.KindFloat, Float: math.Float64frombits(binary.LittleEndian.Uint64(key))}, key[8:]
	case tagString, tagVariant:
		n, used := binary.Uvarint(key)
		v := Value{Kind: vec.KindString, Bytes: key[used : used+int(n)]}
		if tag == tagVariant {
			v.Kind = vec.KindVariant
		}

		return v, key[used+int(n):]
	}

	return Value{Kind: vec.KindNull}, key
}

// Number returns the number that a value is, or holds as a string, as a
// float.
func Number(v Value) (float64, bool) { return number(v) }

// NumberText reads text that holds a number, with white space around it, as
// arithmetic and comparisons read a string: an integer when it is one, else
// a float.
func NumberText(s []byte) (Value, bool) { return numberText(s) }
