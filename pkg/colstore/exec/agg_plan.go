package exec

import (
	"math"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/regex"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// wordOp says how one 64-bit word of a group's state is fed and merged.
type wordOp uint8

const (
	// wordRows counts the rows of the group.
	wordRows wordOp = iota
	// wordCount counts the values of an argument, of every kind it reads.
	wordCount
	wordCountInt
	wordCountFloat
	// wordSumInt and wordSumIntHi are two words in a row: the low 64 bits
	// and high signed 64 bits of an exact signed 128-bit integer sum, fed
	// and merged together at wordSumInt.
	wordSumInt
	wordSumIntHi
	wordMinInt
	wordMaxInt
	wordSumFloat
	wordMinFloat
	wordMaxFloat
	// wordGroup holds the id that every worker shares for the group.
	wordGroup
	// wordVarN, wordVarMean and wordVarM2 are three words in a row: the
	// number of values, their mean and the sum of their squared distances
	// from it, fed and merged together at the first.
	wordVarN
	wordVarMean
	wordVarM2
	// wordFirst, wordLast, wordEarliest and wordLatest hold the key of the
	// row a group picked, its place in the table or its time, and are each
	// followed by a wordPickLoc with the place of that row: part, block and
	// row. The two are fed and merged together.
	wordFirst
	wordLast
	wordEarliest
	wordLatest
	// wordArgMin and wordArgMax pick by the key that an order of the plan
	// computes, and wordFirstRow by place among all rows of the group.
	wordArgMin
	wordArgMax
	wordFirstRow
	wordPickLoc
	// wordState holds the stateRef of a state of variable size, which is
	// fed and merged apart from the words.
	wordState
	// wordZeros counts the zeros of an argument with a percentile sketch.
	wordZeros
)

type wordSpec struct {
	op  wordOp
	arg int
	// by indexes the order of a wordArgMin or a wordArgMax.
	by int
}

// pickOrder is an expression whose numbers order the rows of a pick.
type pickOrder struct {
	expr *sexpr
	// floats is set when the keys compare as floats.
	floats bool
}

func kindBit(k vec.Kind) uint8 { return 1 << k }

const (
	numericKinds = 1<<vec.KindInt | 1<<vec.KindFloat
	// textKinds are the kinds whose values may be numbers.
	textKinds = numericKinds | 1<<vec.KindString
)

// aggArg is an expression that one or more aggregates read.
type aggArg struct {
	expr *sexpr
	// kinds is the set of kinds the argument reads, a bit per kind.
	kinds uint8
	// words and distinct list the state words and the distinct counts that
	// the argument feeds.
	words    []int
	distinct []int
	states   []int
	// stateKinds is the set of kinds whose values the states read.
	stateKinds uint8
	// sketched is set when the argument has the percentile sketch that the
	// words of sketch hold.
	sketched bool
	sketch   sketchWords
	// hll is the state word of an ApproxDistinct on this argument, or -1.
	hll int
	// counted is set when only the number of values is asked for, and
	// numbers when a word reads the numbers of the values, which strings
	// hold too.
	counted bool
	numbers bool
	// picks is set when a group picks a row of the argument, and placed
	// when the argument's words need which rows hold a value but no value.
	picks  bool
	placed bool
}

// aggOut describes how an aggregate's column comes from the state words;
// an index is -1 when the aggregate has no such word.
type aggOut struct {
	fn         AggFunc
	arg        int
	rows       int
	count      int
	countInt   int
	countFloat int
	ints       int
	floats     int
	distinct   int
	// spread is the first of the three words of a variance.
	spread int
	// pick is the word with the place of the row a group picked, and
	// located the column whose value in that row is the aggregate.
	pick    int
	located *sexpr
	// state is the state of an aggregate that has one, such as the extreme
	// string of a Min or a Max whose argument reads strings.
	state int
	// p is the percentage of a Percentile, and limit caps List/Take outputs.
	p     float64
	limit int
}

// aggKeyCol describes one output key column of an aggregation: either a
// variable key stored at varIdx in aggPlan.keys, or a constant value when
// varIdx is negative.
type aggKeyCol struct {
	varIdx int
	val    Value
}

// aggPlan is an aggregation bound to the table: a group's state is a row of
// words, fed per block and merged word by word.
type aggPlan struct {
	keys []*sexpr
	// keyCols describes every output key column in output order, and varCol
	// maps each variable key in keys back to its output column index.
	keyCols []aggKeyCol
	varCol  []int
	names   []string
	args    []aggArg
	words   []wordSpec
	init    []int64
	outs    []aggOut
	// states are the states of variable size.
	states []stateSpec
	// distinct is the number of distinct counts.
	distinct int
	// rows and group index the words of those kinds, -1 without one.
	rows  int
	group int
	// rowsOnly is set when the groups only count their rows.
	rowsOnly bool
	// sharedOnly means the shared key tables and distinct counts contain the whole result.
	sharedOnly bool
	// picks is set when an aggregate picks a row per group, and timePath is
	// the path of the row time when one picks by it, else -1.
	picks    bool
	timePath int
	orders   []pickOrder
	// firstRow is the word of the pick among all rows, -1 without one.
	firstRow int
	// chart, when set, formats, ranks and folds the series key after
	// aggregation. chartDrop is set when a constant series key resolves to
	// null and UseNull is false, so no group survives.
	chart     *ChartSeries
	chartDrop bool
	// hasList is set when any aggregate uses stateList (List or Take), which
	// orders values by snapshot row place.
	hasList bool
}

func (ap *aggPlan) order(by *sexpr) int {
	for i := range ap.orders {
		if sameExpr(ap.orders[i].expr, by) {
			return i
		}
	}
	ap.orders = append(ap.orders, pickOrder{expr: by, floats: by.kinds&kindBit(vec.KindFloat) != 0})

	return len(ap.orders) - 1
}

// pickWord returns the word with the place of the row that op picks for an
// argument, adding the pair of words when it is not there.
func (ap *aggPlan) pickWord(op wordOp, arg, by int) int {
	for i, w := range ap.words {
		if w.op == op && w.arg == arg && w.by == by {
			return i + 1
		}
	}
	ap.words = append(ap.words, wordSpec{op: op, arg: arg, by: by}, wordSpec{op: wordPickLoc, arg: -1})
	ap.picks = true
	if arg >= 0 {
		ap.args[arg].words = append(ap.args[arg].words, len(ap.words)-2)
		ap.args[arg].picks = true
	}

	return len(ap.words) - 1
}

// least reports whether a pick prefers the smaller key.
func (op wordOp) least() bool {
	return op == wordFirst || op == wordEarliest || op == wordArgMin || op == wordFirstRow
}

// orderedFloat maps a float to an integer that orders as the float does.
func orderedFloat(f float64) int64 {
	b := int64(math.Float64bits(f))

	return b ^ (b >> 63 & math.MaxInt64)
}

// mergePick keeps in dst, a key and the place of its row, the better of it
// and another pick; least prefers the smaller key.
func mergePick(dst []int64, key, loc int64, least bool) {
	switch {
	case loc < 0:
		return
	case dst[1] < 0:
	case least && (key < dst[0] || (key == dst[0] && loc < dst[1])):
	case !least && (key > dst[0] || (key == dst[0] && loc > dst[1])):
	default:
		return
	}
	dst[0], dst[1] = key, loc
}

func sameExpr(a, b *sexpr) bool {
	if a.op != b.op || a.path != b.path || a.kind != b.kind || len(a.args) != len(b.args) {
		return false
	}
	if a.op == OpLiteral && (a.lit.Kind != b.lit.Kind || a.lit.Int != b.lit.Int || a.lit.Float != b.lit.Float ||
		a.lit.Bool != b.lit.Bool || string(a.lit.Bytes) != string(b.lit.Bytes)) {
		return false
	}
	// Patterns are not compared.
	if a.op == OpMatch {
		return false
	}
	if a.op == OpFunc && (a.name == "" || a.name != b.name || a.kinds != b.kinds) {
		return false
	}
	if a.op == OpExtract && (a.regex == nil || b.regex == nil ||
		a.regex.Pattern != b.regex.Pattern || a.group != b.group || a.emptyOnMiss != b.emptyOnMiss || a.irText != b.irText) {
		return false
	}
	if a.op == OpRegexpReplace && (a.replace == nil || b.replace == nil ||
		a.replace.Pattern != b.replace.Pattern || a.replacer.Template() != b.replacer.Template() ||
		a.replace.FirstOnly != b.replace.FirstOnly) {
		return false
	}
	if a.op == OpJSONExtract && (a.json == nil || b.json == nil || a.json.Key != b.json.Key) {
		return false
	}
	if a.op == opShredJSON && (a.shred == nil || b.shred == nil ||
		a.shred.target != b.shred.target || a.shred.restPath != b.shred.restPath ||
		a.shred.targetKey != b.shred.targetKey || a.json.Key != b.json.Key) {
		return false
	}
	if a.op == OpLookup && (a.lookup != b.lookup || a.lookupCol != b.lookupCol || a.lookupField != b.lookupField) {
		return false
	}
	if a.op == OpStreamCol && a.streamCol != b.streamCol {
		return false
	}
	for i := range a.args {
		if !sameExpr(a.args[i], b.args[i]) {
			return false
		}
	}

	return true
}

func (ap *aggPlan) arg(e *sexpr) int {
	for i := range ap.args {
		if sameExpr(ap.args[i].expr, e) {
			return i
		}
	}
	ap.args = append(ap.args, aggArg{expr: e, kinds: e.kinds &^ nullBit})

	return len(ap.args) - 1
}

func (ap *aggPlan) word(op wordOp, arg int) int {
	for i, w := range ap.words {
		if w.op == op && w.arg == arg {
			return i
		}
	}
	ap.words = append(ap.words, wordSpec{op: op, arg: arg})
	i := len(ap.words) - 1
	if arg >= 0 {
		ap.args[arg].words = append(ap.args[arg].words, i)
	}

	return i
}

// sumIntWord returns the first of the two words holding the exact signed
// 128-bit integer sum of arg, adding the pair when it is not there.
func (ap *aggPlan) sumIntWord(arg int) int {
	for i, w := range ap.words {
		if w.op == wordSumInt && w.arg == arg {
			return i
		}
	}
	ap.words = append(ap.words, wordSpec{op: wordSumInt, arg: arg}, wordSpec{op: wordSumIntHi, arg: -1})
	i := len(ap.words) - 2
	ap.args[arg].words = append(ap.args[arg].words, i)

	return i
}

// evalConst reports whether e depends on no table columns and evaluates it
// once to its scalar value. Null literals and null results carry vec.KindNull
// (matching operand.computed in scalar.go) so parent ops distinguish null from
// a missing column.
func evalConst(e *sexpr) (Value, bool) {
	switch e.op {
	case OpLiteral:
		if e.lit.IsNull() {
			return Value{Kind: vec.KindNull}, true
		}

		return e.lit, true
	case OpColumn, OpMatchAny, opPlace, opShredJSON, OpLookup, OpStreamCol:
		return Value{}, false
	}
	var stack [4]Value
	vals := stack[:0]
	if len(e.args) > len(stack) {
		vals = make([]Value, 0, len(e.args))
	}
	for _, a := range e.args {
		v, ok := evalConst(a)
		if !ok {
			return Value{}, false
		}
		vals = append(vals, v)
	}
	var v Value
	switch e.op {
	case OpFunc:
		if e.strict {
			for _, a := range vals {
				if a.IsNull() {
					return Value{Kind: vec.KindNull}, true
				}
			}
		}
		fn := e.newFunc()
		v, _ = fn(vals, nil)
	case OpExtract:
		var st regex.State
		v, _ = evalExtractValue(e.regex, e.regexProg, e.group, e.emptyOnMiss, e.irText, vals[0], nil, &st)
	case OpRegexpReplace:
		var st regex.State
		v, _ = evalReplaceValue(e.replace, e.replacer, vals[0], nil, &st)
	case OpJSONExtract:
		v, _ = evalJSONExtractValue(e.json, vals[0], nil)
	default:
		v, _ = scalarValue(e.op, &e.pat, vals, nil)
	}
	if v.IsNull() {
		return Value{Kind: vec.KindNull}, true
	}

	return v, true
}

// canonicalKeyValue normalizes a constant group key as AppendKey and
// appendRowKey do: nulls become the zero Value, whole-number floats become
// integers, and byte slices are copied so they do not alias scratch memory.
func canonicalKeyValue(v Value) Value {
	switch v.Kind {
	case vec.KindBool:
		return Value{Kind: vec.KindBool, Bool: v.Bool}
	case vec.KindInt:
		return Value{Kind: vec.KindInt, Int: v.Int}
	case vec.KindFloat:
		if i, ok := whole(v.Float); ok {
			return Value{Kind: vec.KindInt, Int: i}
		}

		return Value{Kind: vec.KindFloat, Float: v.Float}
	case vec.KindString, vec.KindVariant:
		b := make([]byte, len(v.Bytes))
		copy(b, v.Bytes)

		return Value{Kind: v.Kind, Bytes: b}
	}

	return Value{}
}

// resolveChartConstSeries formats a constant chart series key using the rules
// of finishChart.
func resolveChartConstSeries(cs *ChartSeries, v Value) (label string, drop bool, err error) {
	switch {
	case v.IsNull():
		if !cs.UseNull {
			return "", true, nil
		}

		return cs.NullStr, false, nil
	case v.Kind == vec.KindString:
		return string(v.Bytes), false, nil
	}
	if cs.Format == nil {
		return "", false, unsupported("chart series formatter missing for non-string key")
	}
	var arg [1]Value
	arg[0] = v
	out, _ := cs.Format()(arg[:], nil)
	if out.IsNull() {
		if !cs.UseNull {
			return "", true, nil
		}

		return cs.NullStr, false, nil
	}

	return string(out.Bytes), false, nil
}

func (q *query) aggregate(a *Aggregate) error {
	ap := &aggPlan{rows: -1, group: -1, timePath: -1, firstRow: -1}
	if len(a.Keys) == 0 && len(a.Aggs) == 0 {
		return unsupported("an aggregate needs a key or an aggregate function")
	}
	if a.Chart != nil {
		cs := a.Chart
		if cs.SeriesKey < 0 || cs.SeriesKey >= len(a.Keys) {
			return unsupported("chart series key %d out of range", cs.SeriesKey)
		}
		if cs.ValueAgg < 0 || cs.ValueAgg >= len(a.Aggs) {
			return unsupported("chart value aggregate %d out of range", cs.ValueAgg)
		}
		if cs.Limit < 0 {
			return unsupported("negative chart limit %d", cs.Limit)
		}
	}
	for i, k := range a.Keys {
		e, err := q.scanExpr(k.Expr, 0, true)
		if err != nil {
			return err
		}
		if v, ok := evalConst(e); ok {
			if a.Chart == nil || i != a.Chart.SeriesKey {
				v = canonicalKeyValue(v)
			}
			ap.keyCols = append(ap.keyCols, aggKeyCol{varIdx: -1, val: v})
		} else {
			ap.keyCols = append(ap.keyCols, aggKeyCol{varIdx: len(ap.keys)})
			ap.keys = append(ap.keys, e)
			ap.varCol = append(ap.varCol, i)
		}
		ap.names = append(ap.names, k.Name)
	}
	for _, g := range a.Aggs {
		out := aggOut{fn: g.Func, arg: -1, rows: -1, count: -1, countInt: -1, countFloat: -1, ints: -1, floats: -1, distinct: -1, spread: -1, pick: -1, state: -1}
		if g.Arg == nil {
			if g.Func != Count {
				return unsupported("aggregate %q needs an argument", g.Name)
			}
			out.rows = ap.word(wordRows, -1)
			ap.outs = append(ap.outs, out)
			ap.names = append(ap.names, g.Name)

			continue
		}
		arg := g.Arg
		readsObject := false
		switch g.Func {
		case Count:
			arg = q.countArg(arg)
			readsObject = true
		case FirstRow, First, Last, Earliest, Latest, AnyValue, ArgMin, ArgMax, CountDistinct, ApproxDistinct, List, Take:
			readsObject = true
		}
		e, err := q.scanExpr(arg, 0, readsObject)
		if err != nil {
			return err
		}
		if g.Func == Count {
			e = q.simplifyCountZeroAdd(e)
		}
		if e.op == OpLiteral {
			return unsupported("an aggregate of a literal")
		}
		if g.Func == FirstRow {
			if e.op != OpColumn {
				return unsupported("aggregate %q takes a column", g.Name)
			}
			out.pick, out.located = ap.pickWord(wordFirstRow, -1, -1), e
			ap.firstRow = out.pick - 1
			ap.outs = append(ap.outs, out)
			ap.names = append(ap.names, g.Name)

			continue
		}
		out.arg = ap.arg(e)
		switch g.Func {
		case First, Last, Earliest, Latest, AnyValue:
			if e.op != OpColumn {
				return unsupported("aggregate %q takes a column", g.Name)
			}
			op := wordFirst
			if g.Func != AnyValue {
				op += wordOp(g.Func - First)
			}
			out.pick, out.located = ap.pickWord(op, out.arg, -1), e
			if op >= wordEarliest && ap.timePath < 0 {
				ap.timePath = q.path(part.TimePath)
			}
		case ArgMin, ArgMax:
			if e.op != OpColumn {
				return unsupported("aggregate %q takes a column", g.Name)
			}
			by, err := q.scanExpr(g.By, 0, false)
			if err != nil {
				return err
			}
			if by.kinds&numericKinds == 0 {
				return unsupported("aggregate %q orders by numbers", g.Name)
			}
			out.pick, out.located = ap.pickWord(wordArgMin+wordOp(g.Func-ArgMin), out.arg, ap.order(by)), e
		default:
			kinds := ap.args[out.arg].kinds
			if (g.Func == Sum || g.Func == Avg) && e.op == OpColumn && e.kind == KindAny {
				kinds = q.numericColumnKinds(q.paths[e.path], kinds)
			}
			if err := ap.allocate(&out, g, kinds); err != nil {
				return err
			}
		}
		ap.outs = append(ap.outs, out)
		ap.names = append(ap.names, g.Name)
	}
	ap.finish()
	if ap.hasList {
		if a.Chart != nil {
			return unsupported("chart does not support list or take")
		}
		q.places = true
	}
	if ap.picks {
		q.located = make([]*sexpr, len(ap.names))
		for i, o := range ap.outs {
			q.located[len(ap.keyCols)+i] = o.located
		}
	}
	if a.Chart != nil {
		cs := a.Chart
		kc := &ap.keyCols[cs.SeriesKey]
		if kc.varIdx < 0 {
			label, drop, err := resolveChartConstSeries(cs, kc.val)
			if err != nil {
				return err
			}
			if drop {
				ap.chartDrop = true
			} else {
				b := make([]byte, len(label))
				copy(b, label)
				kc.val = Value{Kind: vec.KindString, Bytes: b}
			}
		} else {
			cp := *cs
			cp.SeriesKey = kc.varIdx
			ap.chart = &cp
		}
	}
	ap.sharedOnly = ap.group >= 0 && ap.distinct == len(ap.outs) && a.Chart == nil
	q.agg = ap

	return nil
}

// countArg rewrites object columns in the value position of a Count to test
// member presence without reading member values.
func (q *query) countArg(e *Expr) *Expr {
	if e == nil {
		return nil
	}
	if e.Op == OpColumn && (e.Kind == KindAny || e.Kind == vec.KindVariant) && q.hasObject(e.Path) {
		cond := Not(IsMissing(e))
		if e.Kind == KindAny {
			cond = Not(Or(IsNull(e), IsMissing(e)))
		}

		return If(cond, Bool(true), &Expr{Op: OpLiteral})
	}
	if e.Op == OpIf && len(e.Args) == 3 {
		a, b := q.countArg(e.Args[1]), q.countArg(e.Args[2])
		if a != e.Args[1] || b != e.Args[2] {
			return If(e.Args[0], a, b)
		}
	}

	return e
}

// numericColumnKinds narrows the sum or average accumulators only when
// every part containing the path can account for all its stored kinds.
func (q *query) numericColumnKinds(path string, fallback uint8) uint8 {
	if q.snap == nil {
		return fallback
	}
	var kinds uint8
	for _, h := range q.snap.Parts() {
		id, ok := h.MetaPathID(path)
		if !ok {
			continue
		}
		stored, ok := h.MetaCachedKinds(id)
		if !ok {
			return fallback
		}
		kinds |= stored
	}
	if kinds&textKinds == 0 {
		return fallback
	}
	return kinds
}

// simplifyCountZeroAdd drops an identity "+ 0" wrapper on Count arguments
// when the operand can hold only numeric or null values in this snapshot,
// allowing COUNT(x + 0) from affine aggregate folding to share the aggArg
// of SUM(x) without running evalInt.
func (q *query) simplifyCountZeroAdd(e *sexpr) *sexpr {
	if e.op == OpIf && len(e.args) == 3 && e.args[2].op == OpLiteral && e.args[2].lit.IsNull() {
		if u := q.stripNumericZeroAdd(e.args[1]); u != e.args[1] {
			cp := *e
			cp.args = []*sexpr{e.args[0], u, e.args[2]}
			return &cp
		}
		return e
	}
	return q.stripNumericZeroAdd(e)
}

func (q *query) stripNumericZeroAdd(e *sexpr) *sexpr {
	if e.op != OpAdd || len(e.args) != 2 {
		return e
	}
	var u *sexpr
	switch {
	case e.args[1].op == OpLiteral && e.args[1].lit.Kind == vec.KindInt && e.args[1].lit.Int == 0:
		u = e.args[0]
	case e.args[0].op == OpLiteral && e.args[0].lit.Kind == vec.KindInt && e.args[0].lit.Int == 0:
		u = e.args[1]
	default:
		return e
	}
	if u.op == OpLiteral {
		return e
	}
	kinds := u.kinds
	if u.op == OpColumn {
		if q.restPath >= 0 || q.extPaths != nil || q.hasObject(q.paths[u.path]) {
			return e
		}
		if u.kind == KindAny {
			kinds = q.numericColumnKinds(q.paths[u.path], kinds)
		}
	}
	if kinds == 0 || kinds&^(numericKinds|nullBit) != 0 {
		return e
	}
	return u
}

// allocate gives aggregate g of argument out.arg the words and the states
// that its function keeps; the functions that pick a row have theirs.
func (ap *aggPlan) allocate(out *aggOut, g Agg, kinds uint8) error {
	var ints, floats wordOp
	switch g.Func {
	case Count:
		out.count = ap.word(wordCount, out.arg)
	case ApproxDistinct:
		out.state = ap.state(stateHLL, out.arg)
	case List:
		out.limit = MaxListed
		out.state = ap.listState(out.arg, out.limit)
		ap.hasList = true
	case Take:
		if g.Size < 0 {
			return unsupported("aggregate %q takes a non-negative size", g.Name)
		}
		out.limit = g.Size
		out.state = ap.listState(out.arg, out.limit)
		ap.hasList = true
	case Percentile:
		if kinds&textKinds == 0 || g.P != g.P || g.P < 0 || g.P > 100 {
			return unsupported("aggregate %q takes numbers and a percentage from 0 to 100", g.Name)
		}
		ap.sketch(out.arg)
		out.p = g.P
	case CountDistinct:
		out.distinct = ap.distinct
		ap.args[out.arg].distinct = append(ap.args[out.arg].distinct, ap.distinct)
		ap.distinct++
	case Sum, Avg:
		ints, floats = wordSumInt, wordSumFloat
	case Min:
		ints, floats = wordMinInt, wordMinFloat
	case Max:
		ints, floats = wordMaxInt, wordMaxFloat
	case Var, Stdev, VarPop, StdevPop:
		if kinds&textKinds == 0 {
			return unsupported("aggregate %q takes numbers", g.Name)
		}
		out.spread = ap.word(wordVarN, out.arg)
		ap.word(wordVarMean, out.arg)
		ap.word(wordVarM2, out.arg)
	default:
		return unsupported("aggregate %q of a function the executor does not compute", g.Name)
	}
	if ints == 0 {
		return nil
	}
	extreme := g.Func == Min || g.Func == Max
	switch {
	case extreme && kinds&(numericKinds|kindBit(vec.KindString)) == 0:
		return unsupported("aggregate %q takes numbers or strings", g.Name)
	case !extreme && kinds&textKinds == 0:
		return unsupported("aggregate %q takes numbers", g.Name)
	case g.Func == Min && kinds&kindBit(vec.KindString) != 0:
		out.state = ap.state(stateMinBytes, out.arg)
	case g.Func == Max && kinds&kindBit(vec.KindString) != 0:
		out.state = ap.state(stateMaxBytes, out.arg)
	}
	// A string may hold a number of either kind.
	if kinds&(kindBit(vec.KindInt)|kindBit(vec.KindString)) != 0 {
		out.countInt = ap.word(wordCountInt, out.arg)
		if ints == wordSumInt {
			out.ints = ap.sumIntWord(out.arg)
		} else {
			out.ints = ap.word(ints, out.arg)
		}
	}
	if kinds&(kindBit(vec.KindFloat)|kindBit(vec.KindString)) != 0 {
		out.countFloat, out.floats = ap.word(wordCountFloat, out.arg), ap.word(floats, out.arg)
	}

	return nil
}

// finish completes a plan whose aggregates have their words: the words
// every plan has, what each argument needs and the first value of every
// word.
func (ap *aggPlan) finish() {
	if ap.distinct > 0 && len(ap.keys) > 0 {
		ap.group = ap.word(wordGroup, -1)
	}
	// Grouped plans with no aggregates need only the set of keys; skip wordRows
	// so group states carry zero words.
	if len(ap.outs) > 0 || len(ap.keys) == 0 || len(ap.words) > 0 || ap.distinct > 0 {
		ap.rows = ap.word(wordRows, -1)
	}
	ap.rowsOnly = ap.distinct == 0 && (len(ap.words) == 0 || (len(ap.words) == 1 && ap.words[0].op == wordRows))
	for i := range ap.args {
		arg := &ap.args[i]
		arg.counted = len(arg.distinct) == 0 && len(arg.states) == 0
		arg.placed = arg.picks && len(arg.distinct) == 0 && len(arg.states) == 0
		arg.numbers = arg.sketched
		arg.hll = ap.hllWord(i)
		for _, w := range arg.words {
			op := ap.words[w].op
			arg.counted = arg.counted && op == wordCount
			arg.placed = arg.placed && (op == wordCount || (op >= wordFirst && op <= wordArgMax))
			arg.numbers = arg.numbers || (op >= wordCountInt && op <= wordMaxFloat) || op == wordVarN
		}
	}
	for _, w := range ap.words {
		v := int64(0)
		switch w.op {
		case wordMinInt:
			v = math.MaxInt64
		case wordMaxInt:
			v = math.MinInt64
		case wordMinFloat:
			v = int64(math.Float64bits(math.Inf(1)))
		case wordMaxFloat:
			v = int64(math.Float64bits(math.Inf(-1)))
		case wordFirst, wordEarliest, wordArgMin, wordFirstRow:
			v = math.MaxInt64
		case wordLast, wordLatest, wordArgMax:
			v = math.MinInt64
		case wordPickLoc:
			v = -1
		}
		ap.init = append(ap.init, v)
	}
}

func wordFloat(w int64) float64 { return math.Float64frombits(uint64(w)) }

// addSpread adds the value x to the three words of a variance.
func addSpread(w []int64, x float64) {
	n := w[0] + 1
	mean := wordFloat(w[1])
	d := x - mean
	mean += d / float64(n)
	w[0], w[1], w[2] = n, floatWord(mean), floatWord(wordFloat(w[2])+d*(x-mean))
}

// spreadValue returns the variance or the standard deviation that fn asks
// for of the values that the three words w of a variance describe; ok is
// false for too few values.
func spreadValue(fn AggFunc, w []int64) (v float64, ok bool) {
	n := w[0]
	if fn == Var || fn == Stdev {
		// The sample variance divides by one less than the values.
		n--
	}
	if n < 1 {
		return 0, false
	}
	if v = wordFloat(w[2]) / float64(n); fn == Stdev || fn == StdevPop {
		v = math.Sqrt(v)
	}

	return v, true
}

// mergeSpread folds the three words src of a variance into dst.
func mergeSpread(dst, src []int64) {
	na, nb := float64(dst[0]), float64(src[0])
	switch {
	case nb == 0:
		return
	case na == 0:
		copy(dst[:3], src[:3])

		return
	}
	d := wordFloat(src[1]) - wordFloat(dst[1])
	dst[2] = floatWord(wordFloat(dst[2]) + wordFloat(src[2]) + d*d*na*nb/(na+nb))
	dst[1] = floatWord(wordFloat(dst[1]) + d*nb/(na+nb))
	dst[0] += src[0]
}

func floatWord(f float64) int64 { return int64(math.Float64bits(f)) }

// addInt64Words adds signed v into the two-word signed 128-bit sum dst[0:2].
func addInt64Words(dst []int64, v int64) {
	lo, carry := bits.Add64(uint64(dst[0]), uint64(v), 0)
	dst[0] = int64(lo)
	dst[1] += (v >> 63) + int64(carry)
}

// addInt128Words adds signed 128-bit (lo, hi) into dst[0:2].
func addInt128Words(dst []int64, lo, hi int64) {
	sumLo, carry := bits.Add64(uint64(dst[0]), uint64(lo), 0)
	dst[0] = int64(sumLo)
	dst[1] += hi + int64(carry)
}

// merge folds the group src, whose states of variable size are in from, into
// dst, whose are in h.
func (ap *aggPlan) merge(h *stateHeap, dst []int64, from *stateHeap, src []int64) {
	ap.mergeWords(dst, src)
	if len(ap.states) != 0 {
		ap.mergeStates(h, dst, &stateSource{heap: from, words: src})
	}
}

// mergeWords folds the words of the state src into dst.
func (ap *aggPlan) mergeWords(dst, src []int64) {
	for i, w := range ap.words {
		switch w.op {
		case wordSumInt:
			addInt128Words(dst[i:i+2], src[i], src[i+1])
		case wordMinInt:
			dst[i] = min(dst[i], src[i])
		case wordMaxInt:
			dst[i] = max(dst[i], src[i])
		case wordSumFloat:
			dst[i] = floatWord(wordFloat(dst[i]) + wordFloat(src[i]))
		case wordMinFloat:
			dst[i] = floatWord(min(wordFloat(dst[i]), wordFloat(src[i])))
		case wordMaxFloat:
			dst[i] = floatWord(max(wordFloat(dst[i]), wordFloat(src[i])))
		case wordGroup:
			dst[i] = src[i]
		case wordVarN:
			mergeSpread(dst[i:i+3], src[i:i+3])
		case wordFirst, wordLast, wordEarliest, wordLatest, wordArgMin, wordArgMax, wordFirstRow:
			mergePick(dst[i:i+2], src[i], src[i+1], w.op.least())
		case wordSumIntHi, wordVarMean, wordVarM2, wordPickLoc, wordState:
		default:
			dst[i] += src[i]
		}
	}
}

// column computes the column of aggregate o for n groups whose states are in
// words and in h; floats says which arguments read a float anywhere, and
// distinct holds the distinct counts by shared group id.
func (ap *aggPlan) column(o *aggOut, words []int64, h *stateHeap, n int, floats []bool, distinct [][]int64, dst *colVec) {
	stride := len(ap.words)
	word := func(g, i int) int64 {
		if i < 0 {
			return 0
		}

		return words[g*stride+i]
	}
	switch o.fn {
	case Count:
		out := dst.bulkInts(n)
		i := o.rows
		if i < 0 {
			i = o.count
		}
		for g := range out {
			out[g] = words[g*stride+i]
		}

		return
	case CountDistinct:
		out := dst.bulkInts(n)
		counts := distinct[o.distinct]
		for g := range out {
			id := 0
			if ap.group >= 0 {
				id = int(words[g*stride+ap.group])
			}
			out[g] = counts[id]
		}

		return
	case First, Last, Earliest, Latest, ArgMin, ArgMax, AnyValue, FirstRow:
		// The place of the row; the value is read once the rows are final.
		out := dst.bulkInts(n)
		for g := range out {
			if out[g] = words[g*stride+o.pick]; out[g] < 0 {
				out[g] = 0
				dst.setNull(g)
			}
		}

		return
	case Percentile:
		out := dst.bulkFloats(n)
		arg := &ap.args[o.arg]
		for g := range out {
			w := words[g*stride : (g+1)*stride]
			s := arg.sketch
			v, ok := ddQuantile(h.get(stateRef(w[s.neg])), h.get(stateRef(w[s.pos])), uint64(w[s.zeros]), o.p/100)
			if out[g] = v; !ok {
				dst.setNull(g)
			}
		}

		return
	case ApproxDistinct:
		out := dst.bulkInts(n)
		at := ap.states[o.state].word
		for g := range out {
			out[g] = hllCount(h.get(stateRef(words[g*stride+at])))
		}

		return
	case List, Take:
		ap.emitListColumn(o, words, h, n, dst)

		return
	case Var, Stdev, VarPop, StdevPop:
		out := dst.bulkFloats(n)
		for g := range out {
			v, ok := spreadValue(o.fn, words[g*stride+o.spread:])
			if out[g] = v; !ok {
				dst.setNull(g)
			}
		}

		return
	}
	if o.state >= 0 && ap.extremes(o, words, h, n, floats[o.arg], dst) {
		return
	}
	sumInt := func(g int) vec.Int128 {
		if o.ints < 0 {
			return vec.Int128{}
		}
		base := g*stride + o.ints

		return vec.Int128{Lo: uint64(words[base]), Hi: words[base+1]}
	}
	if o.fn == Sum && !floats[o.arg] && o.ints >= 0 {
		overflow := false
		for g := 0; g < n; g++ {
			if words[g*stride+o.countInt] != 0 {
				if _, ok := sumInt(g).Int64(); !ok {
					overflow = true

					break
				}
			}
		}
		if overflow {
			dst.reset()
			for g := 0; g < n; g++ {
				if words[g*stride+o.countInt] == 0 {
					dst.appendNull()

					continue
				}
				s := sumInt(g)
				if v, ok := s.Int64(); ok {
					dst.appendInt(vec.KindInt, v)
				} else {
					dst.appendFloat(s.Float64())
				}
			}

			return
		}
	}
	if o.fn != Avg && !floats[o.arg] {
		out := dst.bulkInts(n)
		for g := range out {
			out[g] = word(g, o.ints)
			if word(g, o.countInt) == 0 {
				dst.setNull(g)
			}
		}

		return
	}
	if o.fn != Avg {
		needMixed := false
		for g := 0; g < n; g++ {
			ni, nf := word(g, o.countInt), word(g, o.countFloat)
			if ni > 0 && nf == 0 {
				needMixed = true

				break
			}
			if (o.fn == Min || o.fn == Max) && ni > 0 && nf > 0 {
				iv := word(g, o.ints)
				f := 0.0
				if o.floats >= 0 {
					f = wordFloat(words[g*stride+o.floats])
				}
				if intWinsExtremeExact(o.fn == Max, iv, f) {
					needMixed = true

					break
				}
			}
		}
		if needMixed {
			dst.reset()
			for g := 0; g < n; g++ {
				ni, nf := word(g, o.countInt), word(g, o.countFloat)
				if ni+nf == 0 {
					dst.appendNull()

					continue
				}
				if nf == 0 {
					if o.fn == Sum {
						s := sumInt(g)
						if v, ok := s.Int64(); ok {
							dst.appendInt(vec.KindInt, v)
						} else {
							dst.appendFloat(s.Float64())
						}
					} else {
						dst.appendInt(vec.KindInt, word(g, o.ints))
					}

					continue
				}
				f := 0.0
				if o.floats >= 0 {
					f = wordFloat(words[g*stride+o.floats])
				}
				switch {
				case o.fn == Sum:
					dst.appendFloat(sumInt(g).Float64() + f)
				case ni == 0:
					dst.appendFloat(f)
				default:
					iv := word(g, o.ints)
					if intWinsExtremeExact(o.fn == Max, iv, f) {
						dst.appendInt(vec.KindInt, iv)
					} else if o.fn == Min {
						dst.appendFloat(min(float64(iv), f))
					} else {
						dst.appendFloat(max(float64(iv), f))
					}
				}
			}

			return
		}
	}
	out := dst.bulkFloats(n)
	for g := range out {
		ni, nf := word(g, o.countInt), word(g, o.countFloat)
		if ni+nf == 0 {
			out[g] = 0
			dst.setNull(g)

			continue
		}
		var i float64
		if o.fn == Sum || o.fn == Avg {
			i = sumInt(g).Float64()
		} else {
			i = float64(word(g, o.ints))
		}
		f := 0.0
		if o.floats >= 0 {
			f = wordFloat(words[g*stride+o.floats])
		}
		switch {
		case o.fn == Sum:
			out[g] = i + f
		case o.fn == Avg:
			out[g] = (i + f) / float64(ni+nf)
		case ni == 0:
			out[g] = f
		case nf == 0:
			out[g] = i
		case o.fn == Min:
			out[g] = min(i, f)
		default:
			out[g] = max(i, f)
		}
	}
}

// extremes computes the column of a Min or a Max whose argument reads
// strings, and reports false when no group holds one, which leaves the
// column to the numbers.
func (ap *aggPlan) extremes(o *aggOut, words []int64, h *stateHeap, n int, float bool, dst *colVec) bool {
	stride := len(ap.words)
	at := ap.states[o.state].word
	found := false
	for g := 0; g < n && !found; g++ {
		found = words[g*stride+at] != 0
	}
	if !found {
		return false
	}
	word := func(g, i int) int64 {
		if i < 0 {
			return 0
		}

		return words[g*stride+i]
	}
	dst.reset()
	for g := 0; g < n; g++ {
		s := h.get(stateRef(words[g*stride+at]))
		ni, nf := word(g, o.countInt), word(g, o.countFloat)
		// Numbers sort before strings.
		switch {
		case len(s) != 0 && (o.fn == Max || ni+nf == 0):
			dst.appendBytes(vec.KindString, s[1:])
		case ni+nf == 0:
			dst.appendNull()
		case !float || nf == 0:
			dst.appendInt(vec.KindInt, word(g, o.ints))
		default:
			iv, f := word(g, o.ints), wordFloat(word(g, o.floats))
			switch {
			case ni == 0:
				dst.appendFloat(f)
			case intWinsExtremeExact(o.fn == Max, iv, f):
				dst.appendInt(vec.KindInt, iv)
			case o.fn == Min:
				dst.appendFloat(min(float64(iv), f))
			default:
				dst.appendFloat(max(float64(iv), f))
			}
		}
	}

	return true
}

// intWinsExtremeExact reports whether int64 iv strictly wins MIN/MAX over
// non-NaN float64 f AND cannot be represented without rounding in float64.
func intWinsExtremeExact(isMax bool, iv int64, f float64) bool {
	if f != f {
		return false
	}
	cmp := compareIntFloat(iv, f)
	if (isMax && cmp <= 0) || (!isMax && cmp >= 0) {
		return false
	}

	return compareIntFloat(iv, float64(iv)) != 0
}
