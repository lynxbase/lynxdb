package exec

import (
	"math"

	"github.com/lynxbase/lynxdb/pkg/colstore/regex"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// pexpr is a scalar expression over the columns of an aggregate.
type pexpr struct {
	op   Op
	col  int
	lit  Value
	args []*pexpr
	// slot numbers the buffer that holds a computed node's values.
	slot int
	pat  tokenfilter.Pattern
	// byValue is set for a function computed row by row from values.
	byValue bool
	// rows is set for the total of a count of rows that no filter thins out:
	// the number of rows aggregated, known before the groups are merged.
	rows bool
	// newFunc makes the function of an OpFunc node.
	newFunc func() Func
	// regex, regexProg, group, emptyOnMiss, irText configure an OpExtract node.
	regex       *RegexSpec
	regexProg   *regex.Program
	group       int
	emptyOnMiss bool
	irText      bool
	// replace and replacer configure an OpRegexpReplace node.
	replace  *ReplaceSpec
	replacer *regex.Replacer
	// json configures an OpJSONExtract node.
	json *JSONSpec
	// lookup and lookupCol configure an OpLookup node.
	lookup    *LookupTable
	lookupCol int
}

func (q *query) project(p *Project) error {
	in := q.names
	var names []string
	slots := 0
	for _, e := range p.Exprs {
		pe, err := postExpr(e.Expr, in, &slots)
		if err != nil {
			return err
		}
		q.post = append(q.post, pe)
		names = append(names, e.Name)
	}
	if len(q.post) == 0 {
		return unsupported("a projection without columns")
	}
	for _, pe := range q.post {
		q.totals(pe)
	}
	q.fields = make([]bool, len(q.post))
	if q.located != nil {
		q.final = make([]*sexpr, len(q.post))
		for i, pe := range q.post {
			if pe.op == OpColumn {
				q.final[i] = q.located[pe.col]
				// The first rows of keys are events, whose fields are
				// sparse; what an aggregate picks is null where it has no
				// value.
				q.fields[i] = q.final[i] != nil && q.agg.outs[pe.col-len(q.agg.keyCols)].fn == FirstRow
			} else if pe.locates(q.located) {
				q.early = true
			}
		}
	}
	q.names = names
	if !p.Rest {
		return nil
	}
	last := len(q.post) - 1
	pick := q.post[last]
	if q.located == nil || pick.op != OpColumn || q.located[pick.col] == nil {
		return unsupported("the fields of a row above an aggregate follow a column that picks the row")
	}
	// The place of the row stays what the column holds.
	q.located[pick.col], q.final[last] = nil, nil
	q.rest = true
	q.hidden = append(append(q.hidden, names[:last]...), p.Except...)

	return nil
}

// totals decides how the totals in e become known: the total of a count of
// rows from the scan, any other once every group is merged.
func (q *query) totals(e *pexpr) {
	for _, a := range e.args {
		q.totals(a)
	}
	if e.op != OpTotal {
		return
	}
	if out := e.col - len(q.agg.keyCols); q.having == nil && q.agg.chart == nil && !q.agg.chartDrop && out >= 0 && q.agg.outs[out].fn == Count && q.agg.outs[out].rows >= 0 {
		// Rows are counted as they are scanned, not in key order.
		e.rows, q.ordered = true, nil

		return
	}
	q.early = true
}

// total makes dst n rows of the sum of the numbers in col: an integer when
// all of them are and the sum fits in int64, a float otherwise, and null when
// there is none.
func (p *postEval) total(dst, col *colVec, n int) {
	var ints vec.Int128
	var floats float64
	isFloat, any := false, false
	for i := 0; i < n; i++ {
		if i&1023 == 0 && p.x.check() != nil {
			return
		}
		switch v := col.value(i); v.Kind {
		case vec.KindInt:
			ints.AddInt64(v.Int)
			any = true
		case vec.KindFloat:
			floats, isFloat, any = floats+v.Float, true, true
		}
	}
	if !any {
		dst.reset()
		for i := 0; i < n; i++ {
			if i&1023 == 0 && p.x.check() != nil {
				return
			}
			dst.appendNull()
		}

		return
	}
	if !isFloat {
		if sum, ok := ints.Int64(); ok {
			out := dst.bulkInts(n)
			for i := range out {
				out[i] = sum
			}

			return
		}
	}
	sum := ints.Float64() + floats
	out := dst.bulkFloats(n)
	for i := range out {
		out[i] = sum
	}
}

// locates reports whether the expression reads a column that locates a row.
func (e *pexpr) locates(located []*sexpr) bool {
	for _, a := range e.args {
		if a.locates(located) {
			return true
		}
	}

	return e.op == OpColumn && located[e.col] != nil
}

func postExpr(e *Expr, in []string, slots *int) (*pexpr, error) {
	if e == nil {
		return nil, unsupported("missing expression")
	}
	switch e.Op {
	case OpIn:
		e = inCall(e)
	case OpInNum:
		e = inNumCall(e)
	case OpInSet:
		e = inSetCall(e)
	}
	switch e.Op {
	case OpColumn:
		for i, name := range in {
			if name == e.Path {
				return &pexpr{op: OpColumn, col: i}, nil
			}
		}

		return nil, unsupported("unknown column %q", e.Path)
	case OpLiteral:
		*slots++

		return &pexpr{op: OpLiteral, lit: e.Value, slot: *slots - 1}, nil
	case OpTotal:
		if len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != OpColumn {
			return nil, unsupported("a total takes a column of the aggregate")
		}
		of, err := postExpr(e.Args[0], in, slots)
		if err != nil {
			return nil, err
		}
		*slots++

		return &pexpr{op: OpTotal, col: of.col, slot: *slots - 1}, nil
	case OpHourOfDay, OpMinuteOfHour, OpSecondOfMinute, OpDayOfMonth, OpMonthOfYear, OpYear,
		OpAdd, OpSub, OpMul, OpDiv:
		want := 2
		if isTimePartOp(e.Op) {
			want = 1
		}
		if len(e.Args) != want {
			return nil, unsupported("wrong number of arguments")
		}
		*slots++
		pe := &pexpr{op: e.Op, slot: *slots - 1}
		for _, a := range e.Args {
			arg, err := postExpr(a, in, slots)
			if err != nil {
				return nil, err
			}
			pe.args = append(pe.args, arg)
		}

		return pe, nil
	}

	least, most := arity(e.Op)
	if e.Op == OpFunc && e.NewFunc != nil && len(e.Args) != 0 {
		least, most = 1, -1
	}
	if least == 0 || len(e.Args) < least || (most >= 0 && len(e.Args) > most) {
		return nil, unsupported("expression over an aggregate")
	}
	var regexProg *regex.Program
	if e.Op == OpExtract {
		if e.Regex == nil || (e.Regex.Re == nil && e.Regex.Prog == nil) || len(e.Args) != 1 || e.Args[0] == nil {
			return nil, unsupported("invalid regex extract expression")
		}
		var err error
		if regexProg, err = ensureRegexProg(e.Regex); err != nil || e.Group < 0 || e.Group > regexProg.NumSubexp() {
			return nil, unsupported("invalid regex extract expression")
		}
	}
	var replacer *regex.Replacer
	if e.Op == OpRegexpReplace {
		if e.Replace == nil || len(e.Args) != 1 || e.Args[0] == nil {
			return nil, unsupported("invalid regexp replace expression")
		}
		var err error
		if replacer, err = ensureReplacer(e.Replace); err != nil {
			return nil, unsupported("invalid regexp replace expression")
		}
	}
	if e.Op == OpJSONExtract {
		if e.JSON == nil || len(e.Args) != 1 || e.Args[0] == nil {
			return nil, unsupported("invalid json_extract expression")
		}
	}
	if e.Op == OpLookup {
		if e.Lookup == nil || len(e.Args) == 0 || len(e.Args) != e.Lookup.NumKeys() {
			return nil, unsupported("invalid lookup expression")
		}
		if e.LookupCol != LookupMatchCol && (e.LookupCol < 0 || e.LookupCol >= e.Lookup.NumCols()) {
			return nil, unsupported("invalid lookup column %d", e.LookupCol)
		}
	}
	*slots++
	pe := &pexpr{
		op:          e.Op,
		pat:         e.Pattern,
		slot:        *slots - 1,
		byValue:     true,
		newFunc:     e.NewFunc,
		regex:       e.Regex,
		regexProg:   regexProg,
		group:       e.Group,
		emptyOnMiss: e.EmptyOnMiss,
		irText:      e.IRText,
		replace:     e.Replace,
		replacer:    replacer,
		json:        e.JSON,
		lookup:      e.Lookup,
		lookupCol:   e.LookupCol,
	}
	for _, a := range e.Args {
		arg, err := postExpr(a, in, slots)
		if err != nil {
			return nil, err
		}
		pe.args = append(pe.args, arg)
	}

	return pe, nil
}

// postEval computes a projection over batches of aggregate rows.
type postEval struct {
	// Early field resolution evaluates all groups at once. Other calls
	// are already bounded by the merger's batch size.
	x *execution

	// fns holds the functions of the OpFunc nodes this evaluator computed.
	fns map[*pexpr]Func
	// rows is the number of rows the query aggregated.
	rows int64
	tmp  []colVec
	out  []colVec
	// args, vals, text, reState, and jsonEval serve functions computed from values.
	args     []*colVec
	vals     []Value
	text     []byte
	reState  regex.State
	jsonEval JSONEvaluator
}

func (p *postEval) held() int {
	n := p.reState.HeldBytes()
	for i := range p.tmp {
		n += p.tmp[i].held()
	}

	return n
}

// run returns the projected columns of the n rows of in; they alias in and
// the evaluator's buffers until the next run.
func (p *postEval) run(q *query, in []colVec, n int) []colVec {
	p.out = fit(p.out, len(q.post))
	for i, e := range q.post {
		v := p.eval(e, in, n)
		if v == nil {
			return nil
		}
		p.out[i] = *v
	}

	return p.out
}

func (p *postEval) buf(slot int) *colVec {
	if slot >= len(p.tmp) {
		p.tmp = fit(p.tmp, slot+1)
	}

	return &p.tmp[slot]
}

func (p *postEval) eval(e *pexpr, in []colVec, n int) *colVec {
	switch e.op {
	case OpTotal:
		out := p.buf(e.slot)
		if e.rows {
			all := out.bulkInts(n)
			for i := range all {
				all[i] = p.rows
			}

			return out
		}
		p.total(out, &in[e.col], n)
		if p.x.check() != nil {
			return nil
		}

		return out
	case OpColumn:
		return &in[e.col]
	case OpLiteral:
		out := p.buf(e.slot)
		out.reset()
		for i := 0; i < n; i++ {
			if i&1023 == 0 && p.x.check() != nil {
				return nil
			}
			out.appendValue(e.lit)
		}

		return out
	case OpHourOfDay, OpMinuteOfHour, OpSecondOfMinute, OpDayOfMonth, OpMonthOfYear, OpYear:
		a := p.eval(e.args[0], in, n)
		if a == nil {
			return nil
		}
		out := p.buf(e.slot)
		if a.kind == vec.KindInt {
			vals := out.bulkInts(n)
			evalTimePartSlice(e.op, vals, a.ints[:n])

			return out
		}
		out.reset()
		for i := 0; i < n; i++ {
			if i&1023 == 0 && p.x.check() != nil {
				return nil
			}
			if v := a.value(i); v.Kind == vec.KindInt {
				out.appendInt(vec.KindInt, evalTimePart(e.op, v.Int))
			} else {
				out.appendNull()
			}
		}

		return out
	}
	if e.byValue {
		return p.byValue(e, in, n)
	}
	a := p.eval(e.args[0], in, n)
	if a == nil {
		return nil
	}
	out := p.buf(e.slot)
	if lit := e.args[1]; lit.op == OpLiteral && lit.lit.Kind == vec.KindInt && a.kind == vec.KindInt && (e.op != OpDiv || lit.lit.Int != 0) {
		vals, x, y := out.bulkInts(n), a.ints[:n], lit.lit.Int
		switch {
		case e.op == OpAdd:
			for i := range vals {
				vals[i] = x[i] + y
			}
		case e.op == OpSub:
			for i := range vals {
				vals[i] = x[i] - y
			}
		case e.op == OpMul:
			for i := range vals {
				vals[i] = x[i] * y
			}
		case y == -1:
			for i := range vals {
				vals[i] = -x[i]
			}
		default:
			for i := range vals {
				vals[i] = x[i] / y
			}
		}

		return out
	}
	b := p.eval(e.args[1], in, n)
	if b == nil {
		return nil
	}
	if a.kind == vec.KindInt && b.kind == vec.KindInt && e.op != OpDiv {
		vals := out.bulkInts(n)
		x, y := a.ints[:n], b.ints[:n]
		switch e.op {
		case OpAdd:
			for i := range vals {
				vals[i] = x[i] + y[i]
			}
		case OpSub:
			for i := range vals {
				vals[i] = x[i] - y[i]
			}
		default:
			for i := range vals {
				vals[i] = x[i] * y[i]
			}
		}

		return out
	}
	out.reset()
	var args [2]Value
	for i := 0; i < n; i++ {
		if i&1023 == 0 && p.x.check() != nil {
			return nil
		}
		args[0], args[1] = a.value(i), b.value(i)
		var v Value
		v, p.text = scalarValue(e.op, nil, args[:], p.text[:0])
		out.appendValue(v)
	}

	return out
}

// byValue computes a function row by row from the values of its arguments.
func (p *postEval) byValue(e *pexpr, in []colVec, n int) *colVec {
	base := len(p.args)
	for _, a := range e.args {
		v := p.eval(a, in, n)
		if v == nil {
			return nil
		}
		p.args = append(p.args, v)
	}
	args := p.args[base:]
	p.vals = fit(p.vals, len(args))
	out := p.buf(e.slot)
	out.reset()
	var fn Func
	if e.op == OpFunc {
		if fn = p.fns[e]; fn == nil {
			if p.fns == nil {
				p.fns = map[*pexpr]Func{}
			}
			fn = e.newFunc()
			p.fns[e] = fn
		}
	}
	var pm tokenfilter.Matcher
	if e.op == OpMatch {
		pm = e.pat.Matcher()
		defer pm.Close()
	}
	for i := 0; i < n; i++ {
		if i&1023 == 0 && p.x.check() != nil {
			return nil
		}
		for k, a := range args {
			// A column of an aggregate holds a value or a null.
			if p.vals[k] = a.value(i); p.vals[k].Kind == KindAny {
				p.vals[k].Kind = vec.KindNull
			}
		}
		var v Value
		switch {
		case fn != nil:
			v, p.text = fn(p.vals, p.text[:0])
		case e.op == OpExtract:
			v, p.text = evalExtractValue(e.regex, e.regexProg, e.group, e.emptyOnMiss, e.irText, p.vals[0], p.text[:0], &p.reState)
		case e.op == OpRegexpReplace:
			v, p.text = evalReplaceValue(e.replace, e.replacer, p.vals[0], p.text[:0], &p.reState)
		case e.op == OpMatch:
			if p.vals[0].Kind == vec.KindString {
				v = boolValue(pm.Match(p.vals[0].Bytes))
			}
		case e.op == OpJSONExtract:
			v, p.text = p.jsonEval.EvalSpec(e.json, p.vals[0], p.text[:0])
		case e.op == OpLookup:
			v, p.text = e.lookup.EvalValue(e.lookupCol, p.vals, p.text[:0])
		default:
			v, p.text = scalarValue(e.op, &e.pat, p.vals, p.text[:0])
		}
		out.appendValue(v)
	}
	p.args = p.args[:base]

	return out
}

// arith applies an arithmetic operation to two values, a string read as
// the number it holds: integers stay integers, a float makes the result a
// float, and anything else, like a division or a remainder by zero, gives
// null.
func arith(op Op, a, b Value) Value {
	var ok bool
	if a, ok = numeric(a); !ok {
		return Value{}
	}
	if b, ok = numeric(b); !ok {
		return Value{}
	}
	if a.Kind == vec.KindInt && b.Kind == vec.KindInt {
		x, y := a.Int, b.Int
		switch op {
		case OpAdd:
			x += y
		case OpSub:
			x -= y
		case OpMul:
			x *= y
		default:
			switch y {
			case 0:
				return Value{}
			case -1:
				// The quotient of the least integer overflows.
				if op == OpMod {
					x = 0
				} else {
					x = -x
				}
			default:
				if op == OpMod {
					x %= y
				} else {
					x /= y
				}
			}
		}

		return Value{Kind: vec.KindInt, Int: x}
	}
	x, _ := number(a)
	y, _ := number(b)
	switch op {
	case OpAdd:
		x += y
	case OpSub:
		x -= y
	case OpMul:
		x *= y
	case OpMod:
		if y == 0 {
			return Value{}
		}
		x = math.Mod(x, y)
	default:
		if y == 0 {
			return Value{}
		}
		x /= y
	}

	return Value{Kind: vec.KindFloat, Float: x}
}

// number returns the number a value is or holds as a float.
func number(v Value) (float64, bool) {
	switch v.Kind {
	case vec.KindInt:
		return float64(v.Int), true
	case vec.KindFloat:
		return v.Float, true
	case vec.KindString:
		if n, ok := numberText(v.Bytes); ok {
			return number(n)
		}
	}

	return 0, false
}
