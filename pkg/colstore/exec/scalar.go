package exec

import (
	"errors"
	"math"
	"math/bits"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// The scalar evaluator computes an expression for the selected rows of a
// block as an operand: one column per kind that the rows hold, like the
// columns of a path. A node whose only input that varies is a dictionary
// column is computed once per dictionary entry; arithmetic and comparisons
// of numbers of one kind run as loops over typed slices; everything else is
// computed row by row from values, which defines what every function means.

const (
	nullBit  = uint8(1) << vec.KindNull
	allKinds = 1<<vec.KindBool | 1<<vec.KindInt | 1<<vec.KindFloat | 1<<vec.KindString | 1<<vec.KindVariant
)

// arity returns how many arguments a scalar function takes, most of them
// unbounded when negative, and zero for an operation that is not one.
func arity(op Op) (least, most int) {
	switch op {
	case OpHourOfDay, OpMinuteOfHour, OpSecondOfMinute, OpDayOfMonth, OpMonthOfYear, OpYear,
		OpIsNull, OpIsMissing, OpNot, OpNeg, OpMatch, OpExtract, OpLength, OpByteLength, OpRegexpReplace, OpJSONExtract, OpLower, OpUpper:
		return 1, 1
	case OpAdd, OpSub, OpMul, OpDiv, OpMod, OpBin, OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpIndexOf:
		return 2, 2
	case OpSubstr:
		return 2, 3
	case OpIf:
		return 3, 3
	case OpCase:
		return 2, -1
	case OpCoalesce, OpAnd, OpOr, OpConcat, OpLookup:
		return 1, -1
	}

	return 0, 0
}

// resultKinds returns the kinds a function of the given arguments can give.
func resultKinds(op Op, args []*sexpr) uint8 {
	union := func(from, step int) uint8 {
		var k uint8
		for i := from; i < len(args); i += step {
			k |= args[i].kinds
		}

		return k &^ nullBit
	}
	switch op {
	case OpNeg:
		a := args[0].kinds
		k := a & numericKinds
		if a&kindBit(vec.KindString) != 0 {
			k |= numericKinds
		}

		return k
	case OpAdd, OpSub, OpMul, OpDiv, OpMod, OpBin:
		a, b := args[0].kinds, args[1].kinds
		var k uint8
		if a&b&kindBit(vec.KindInt) != 0 {
			k |= kindBit(vec.KindInt)
		}
		if (a|b)&kindBit(vec.KindFloat) != 0 && a&numericKinds != 0 && b&numericKinds != 0 {
			k |= kindBit(vec.KindFloat)
		}
		// A string reads as either kind of number.
		text := numericKinds | kindBit(vec.KindString)
		if (a|b)&kindBit(vec.KindString) != 0 && a&text != 0 && b&text != 0 {
			k |= numericKinds
		}
		if op == OpAdd {
			k |= a & b & kindBit(vec.KindString)
		}

		return k
	case OpHourOfDay, OpMinuteOfHour, OpSecondOfMinute, OpDayOfMonth, OpMonthOfYear, OpYear,
		OpIndexOf, OpLength, OpByteLength:
		return kindBit(vec.KindInt)
	case OpExtract, OpRegexpReplace, OpConcat, OpLower, OpUpper, OpSubstr:
		return kindBit(vec.KindString)
	case OpIf:
		return union(1, 1)
	case OpCase:
		return union(1, 2) | args[len(args)-1].kinds&^nullBit
	case OpCoalesce:
		return union(0, 1)
	}

	return kindBit(vec.KindBool)
}

// strict reports whether a built-in operation gives no value when an argument
// has none.
func strict(op Op) bool {
	switch op {
	case OpIf, OpCase, OpCoalesce, OpIsNull, OpIsMissing, OpAnd, OpOr, OpFunc, OpExtract, OpLookup:
		return false
	}

	return true
}

// isStrict reports whether e gives no value when any argument is null or
// missing.
func (e *sexpr) isStrict() bool { return e.strict || strict(e.op) }

// operand is what an expression holds in the selected rows of a block: at
// most one column per kind, a row having a value in at most one of them.
// The columns are indexed by block row, or by selected row when dense is set.
type operand struct {
	cols  [kindSlots + 1]*vec.Column
	dense bool
	// computed is set for the outcome of a function, where a row without a
	// value holds a null instead of nothing.
	computed bool
}

// at returns the value of row r.
func (o *operand) at(r int) Value {
	for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
		c := o.cols[kind]
		if c == nil || !c.IsValid(r) {
			continue
		}
		switch kind {
		case vec.KindNull:
			return Value{Kind: kind}
		case vec.KindBool:
			return Value{Kind: kind, Bool: c.Bool(r)}
		case vec.KindInt:
			return Value{Kind: kind, Int: c.Int(r)}
		case vec.KindFloat:
			return Value{Kind: kind, Float: c.Float(r)}
		}

		return Value{Kind: kind, Bytes: c.Bytes(r)}
	}
	if o.computed {
		return Value{Kind: vec.KindNull}
	}

	return Value{}
}

// empty reports whether no row of the operand has a value.
func (o *operand) empty() bool {
	for _, c := range o.cols {
		if c != nil {
			return false
		}
	}

	return true
}

// emptyNonNull reports whether no row of the operand holds a non-null value.
func (o *operand) emptyNonNull() bool {
	for k := vec.KindBool; k <= vec.KindVariant; k++ {
		if o.cols[k] != nil {
			return false
		}
	}

	return true
}

// only returns the column of an operand that holds values of one kind.
func (o *operand) only() *vec.Column {
	var one *vec.Column
	for _, c := range o.cols {
		if c == nil {
			continue
		}
		if one != nil {
			return nil
		}
		one = c
	}

	return one
}

// onlyNonNull returns the single non-null column of o, or nil.
func (o *operand) onlyNonNull() *vec.Column {
	var one *vec.Column
	for k := vec.KindBool; k <= vec.KindVariant; k++ {
		c := o.cols[k]
		if c == nil {
			continue
		}
		if one != nil {
			return nil
		}
		one = c
	}

	return one
}

// errComputedStrings fails a query whose expression gives the rows of one
// block more bytes of strings than 32-bit offsets address.
var errComputedStrings = errors.New("exec: the strings an expression gives for one block pass 4 GiB")

// builder collects the values of rows, each of any kind, into an operand
// indexed by selected row.
type builder struct {
	cols   [kindSlots + 1]vec.Column
	count  [kindSlots + 1]int
	filled [kindSlots + 1]int
	n      int
	// long is set when the strings of a kind would pass what the offsets of
	// a column address.
	long bool
}

func (b *builder) begin(n int) {
	b.n, b.count, b.filled, b.long = n, [kindSlots + 1]int{}, [kindSlots + 1]int{}, false
}

func (b *builder) held() int {
	n := 0
	for i := range b.cols {
		n += b.cols[i].Retained()
	}

	return n
}

func (b *builder) putNull(j int) {
	c := &b.cols[vec.KindNull]
	if b.count[vec.KindNull] == 0 {
		c.Kind, c.Layout, c.Rows = vec.KindNull, vec.Flat, b.n
		c.UseValid(b.n)
	}
	b.count[vec.KindNull]++
	c.Valid.Set(j)
}

func (b *builder) put(j int, v Value) {
	k := v.Kind
	if v.IsNull() {
		return
	}
	c := &b.cols[k]
	if b.count[k] == 0 {
		c.Kind, c.Layout, c.Rows = k, vec.Flat, b.n
		c.UseValid(b.n)
		switch k {
		case vec.KindInt:
			c.Ints = sized(c.Ints, b.n)
			clear(c.Ints)
		case vec.KindFloat:
			c.Floats = sized(c.Floats, b.n)
			clear(c.Floats)
		case vec.KindBool:
			c.Bools = sized(c.Bools, vec.BitmapWords(b.n))
			clear(c.Bools)
		case vec.KindString, vec.KindVariant:
			c.Offsets, c.Data = sized(c.Offsets, b.n+1), c.Data[:0]
		}
	}
	b.count[k]++
	c.Valid.Set(j)
	switch k {
	case vec.KindInt:
		c.Ints[j] = v.Int
	case vec.KindFloat:
		c.Floats[j] = v.Float
	case vec.KindBool:
		if v.Bool {
			c.Bools.Set(j)
		}
	case vec.KindString, vec.KindVariant:
		if uint64(len(c.Data))+uint64(len(v.Bytes)) > math.MaxUint32 {
			b.long = true

			return
		}
		end := uint32(len(c.Data))
		for r := b.filled[k]; r <= j; r++ {
			c.Offsets[r] = end
		}
		b.filled[k] = j + 1
		c.Data = append(c.Data, v.Bytes...)
	}
}

func (b *builder) finish() (operand, error) {
	if b.long {
		return operand{}, errComputedStrings
	}
	o := operand{dense: true, computed: true}
	for k := vec.KindNull; k <= vec.KindVariant; k++ {
		if b.count[k] == 0 {
			continue
		}
		c := &b.cols[k]
		if k == vec.KindString || k == vec.KindVariant {
			end := uint32(len(c.Data))
			for r := b.filled[k]; r <= b.n; r++ {
				c.Offsets[r] = end
			}
		}
		if b.count[k] == b.n {
			c.Valid = nil
		}
		o.cols[k] = c
	}

	return o, nil
}

// scalarOut is the memory of one computed node of an expression.
type scalarOut struct {
	row, ent  builder
	lit, dict vec.Column
	entries   vec.Column
	// absent holds the bytes of what the node gives for a row without the
	// dictionary column's value.
	absent []byte
	buf    []byte
	// codes holds the kind of each block row and bools the bits of a
	// boolean outcome; codes16, dictData, and dictOffs hold compacted
	// string dictionaries.
	codes      []uint8
	codes16    []uint16
	dictData   []byte
	dictOffs   []uint32
	bools      vec.Bitmap
	ints       [2][]int64
	floats     [2][]float64
	valid      [3][]uint8
	lits       [1]uint64
	constInt   [1]int64
	constFloat [1]float64
	// Lazy conditional / coalesce working buffers and dictionary merger.
	remPos   []uint32
	nextRem  []uint32
	matchPos []uint32
	subIdx   []uint32
	matchIdx []uint32
	merger   branchMerger
	// Per-block memoization state for shared expressions (operand and evalInt).
	memoGen    uint64
	memoSelGen uint64
	memoFull   bool
	memoN      int
	memoIdx    *uint32
	memoOp     operand
	intGen     uint64
	intSelGen  uint64
	intFull    bool
	intN       int
	intIdx     *uint32
	intValid   bool
}

// empty truncates the query-scoped lazy buffers so held counts only what the
// current query uses.
func (s *scalarOut) empty() {
	s.codes16, s.dictData, s.dictOffs = s.codes16[:0], s.dictData[:0], s.dictOffs[:0]
	s.remPos, s.nextRem, s.matchPos = s.remPos[:0], s.nextRem[:0], s.matchPos[:0]
	s.subIdx, s.matchIdx = s.subIdx[:0], s.matchIdx[:0]
	s.merger.empty()
	s.memoGen, s.intGen = 0, 0
	s.memoOp = operand{}
}

func (s *scalarOut) held() int {
	n := s.row.held() + s.ent.held() + cap(s.absent) + cap(s.buf) + cap(s.codes) + 8*cap(s.bools) +
		2*used(s.codes16) + used(s.dictData) + 4*used(s.dictOffs) +
		4*(used(s.remPos)+used(s.nextRem)+used(s.matchPos)+used(s.subIdx)+used(s.matchIdx)) +
		s.merger.held()
	for i := range s.ints {
		n += 8*cap(s.ints[i]) + 8*cap(s.floats[i])
	}
	for i := range s.valid {
		n += cap(s.valid[i])
	}

	return n
}

// literal returns a constant operand.
func (w *worker) literal(e *sexpr, n int) operand {
	o := operand{dense: true, computed: true}
	v := e.lit
	if v.IsNull() {
		return o
	}
	s := &w.outs[e.slot]
	c := &s.lit
	*c = vec.Column{Kind: v.Kind, Layout: vec.Const, Rows: n, Ints: c.Ints[:0], Floats: c.Floats[:0], Offsets: c.Offsets[:0]}
	switch v.Kind {
	case vec.KindInt:
		c.Ints = append(c.Ints, v.Int)
	case vec.KindFloat:
		c.Floats = append(c.Floats, v.Float)
	case vec.KindBool:
		s.lits[0] = uint64(btoi(v.Bool))
		c.Bools = s.lits[:]
	case vec.KindString, vec.KindVariant:
		c.Offsets, c.Data = append(c.Offsets, 0, uint32(len(v.Bytes))), v.Bytes
	}
	o.cols[v.Kind] = c

	return o
}

// emptyObjectBytes is the variant encoding of {}.
var emptyObjectBytes = []byte{0x07, 0, 0, 0, 0}

// fullBlockOperand reports whether every non-nil column in o covers all rows
// of the open block, so it can be indexed directly by block row.
func fullBlockOperand(o *operand, rows int) bool {
	for k := vec.KindNull; k <= vec.KindVariant; k++ {
		if c := o.cols[k]; c != nil && c.Rows != rows {
			return false
		}
	}

	return true
}

// operand computes e for the n selected rows of the open block, the rows
// listed in idx or the first n when idx is nil.
func (w *worker) operand(e *sexpr, n int, idx []uint32) (operand, error) {
	switch e.op {
	case OpColumn:
		var o operand
		for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
			if e.kinds&kindBit(kind) == 0 {
				continue
			}
			c, err := w.column(e.path, kind)
			if err != nil {
				return o, err
			}
			o.cols[kind] = c
		}
		if len(e.members) > 0 {
			if err := w.memberObjects(e, &o); err != nil {
				return o, err
			}
		}

		return o, nil
	case OpLiteral:
		return w.literal(e, n), nil
	case OpExtract:
		return w.evalExtract(e, n, idx)
	case OpJSONExtract:
		return w.evalJSONExtract(e, n, idx)
	}
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	if e.memoize {
		s := &w.outs[e.slot]
		if s.memoGen == w.blockGen {
			if s.memoFull || (s.memoSelGen == w.selGen && s.memoN == n && s.memoIdx == unsafe.SliceData(idx)) {
				return s.memoOp, nil
			}
		}
	}
	if e.parentMemo != nil {
		ps := &w.outs[e.parentMemo.slot]
		if ps.memoGen == w.blockGen && ps.memoFull {
			return ps.memoOp, nil
		}
	}
	o, err := w.evalOperand(e, n, idx)
	if err != nil {
		return operand{}, err
	}
	if e.memoize {
		s := &w.outs[e.slot]
		full := idx == nil && n == w.rows && fullBlockOperand(&o, w.rows)
		if full && !o.empty() {
			o.dense = false
		}
		s.memoGen = w.blockGen
		s.memoSelGen = w.selGen
		s.memoFull = full
		s.memoN = n
		s.memoIdx = unsafe.SliceData(idx)
		s.memoOp = o
	}

	return o, nil
}

func (w *worker) evalOperand(e *sexpr, n int, idx []uint32) (operand, error) {
	switch {
	case (e.op == OpLength || e.op == OpByteLength) && (!e.ints || (!e.memoize && e.parentMemo == nil)):
		return w.evalLength(e, n, idx)
	case e.op == OpLookup:
		return w.evalLookup(e, n, idx)
	case e.op == OpStreamCol:
		return w.streamCols[e.streamCol], nil
	case e.op == OpRegexpReplace:
		return w.evalRegexpReplace(e, n, idx)
	case e.op == OpLower || e.op == OpUpper:
		return w.evalCase(e, n, idx)
	case e.op == OpSubstr:
		return w.evalSubstr(e, n, idx)
	case e.op == OpConcat:
		return w.evalConcat(e, n, idx)
	case e.op == OpMatch:
		return w.evalMatch(e, n, idx)
	case e.op == opShredJSON:
		return w.evalShreddedJSON(e, n, idx)
	case e.ints:
		return w.intOperand(e, n, idx)
	case e.args[0].op == OpColumn && (e.op == OpIsNull || e.op == OpIsMissing):
		return w.kindOperand(e)
	case e.op == OpIf || e.op == OpCase:
		return w.evalLazyConditional(e, n, idx)
	case e.op == OpCoalesce:
		return w.evalLazyCoalesce(e, n, idx)
	}
	base := len(w.opers)
	defer func() { w.opers = w.opers[:base] }()
	for _, a := range e.args {
		o, err := w.operand(a, n, idx)
		if err != nil {
			return operand{}, err
		}
		w.opers = append(w.opers, o)
	}
	args := w.opers[base:]
	if o, ok := w.boolean(e, args, n, idx); ok {
		return o, nil
	}
	if k := loneDictionary(e, args, n); k >= 0 {
		return w.overEntries(e, args, k, n, idx)
	}
	if k0, k1 := pairDictionary(e, args, n); k0 >= 0 {
		return w.overPairEntries(e, args, k0, k1, n, idx)
	}
	if o, ok := w.numeric(e, args, n, idx); ok {
		return o, nil
	}

	return w.byRow(e, args, n, idx, &w.outs[e.slot].row)
}

// evalMatch evaluates OpMatch (regexp_match / like / contains) directly on
// string columns using batch AppendMatches or a single reusable pattern Matcher,
// eliminating per-row Value boxing and per-row sync.Pool acquisition.
func (w *worker) evalMatch(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	srcOp, err := w.operand(e.args[0], n, idx)
	if err != nil {
		return operand{}, err
	}
	src := srcOp.cols[vec.KindString]
	if src == nil {
		return operand{dense: true, computed: true}, nil
	}
	s := &w.outs[e.slot]
	gather := idx != nil && !srcOp.dense

	switch src.Layout {
	case vec.Const:
		if src.DictLen() == 0 {
			return operand{dense: true, computed: true}, nil
		}
		s.lits[0] = uint64(btoi(e.pat.Match(src.DictValue(0))))
		if src.Valid == nil {
			s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: n, Bools: s.lits[:]}
			o := operand{dense: true, computed: true}
			o.cols[vec.KindBool] = &s.dict

			return o, nil
		}
		s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: src.Rows, Valid: src.Valid, Bools: s.lits[:]}
		o := operand{dense: srcOp.dense, computed: true}
		o.cols[vec.KindBool] = &s.dict

		return o, nil

	case vec.Dict:
		entries := src.DictLen()
		if entries == 0 {
			return operand{dense: true, computed: true}, nil
		}
		if entries < n {
			matched := e.pat.AppendMatches(s.remPos[:0], src.Offsets[:entries+1], src.Data)
			s.remPos = matched
			if len(matched) == 0 || len(matched) == entries {
				s.lits[0] = uint64(btoi(len(matched) == entries))
				if src.Valid == nil {
					s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: n, Bools: s.lits[:]}
					o := operand{dense: true, computed: true}
					o.cols[vec.KindBool] = &s.dict

					return o, nil
				}
				s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: src.Rows, Valid: src.Valid, Bools: s.lits[:]}
				o := operand{dense: srcOp.dense, computed: true}
				o.cols[vec.KindBool] = &s.dict

				return o, nil
			}
			table := sized(s.buf, max(entries, 256))
			s.buf = table
			clear(table)
			for _, code := range matched {
				table[code] = 0xFF
			}
			if gather && n < src.Rows/4 {
				s.bools = sized(s.bools, vec.BitmapWords(n))
				clear(s.bools)
				var outValid vec.Bitmap
				validCount := 0
				if src.Valid != nil {
					outValid = s.row.cols[vec.KindBool].UseValid(n)
				}
				if len(src.Codes8) != 0 {
					codes := src.Codes8
					for j, r := range idx[:n] {
						if outValid != nil {
							if !src.Valid.Get(int(r)) {
								continue
							}
							outValid.Set(j)
							validCount++
						}
						if table[codes[r]] != 0 {
							s.bools.Set(j)
						}
					}
				} else {
					codes := src.Codes16
					for j, r := range idx[:n] {
						if outValid != nil {
							if !src.Valid.Get(int(r)) {
								continue
							}
							outValid.Set(j)
							validCount++
						}
						if table[codes[r]] != 0 {
							s.bools.Set(j)
						}
					}
				}
				if outValid != nil {
					if validCount == 0 {
						return operand{dense: true, computed: true}, nil
					}
					if validCount == n {
						outValid = nil
					}
				}
				s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Flat, Rows: n, Valid: outValid, Bools: s.bools}
				o := operand{dense: true, computed: true}
				o.cols[vec.KindBool] = &s.dict

				return o, nil
			}
			mask := sized(s.valid[2], src.Rows)
			s.valid[2] = mask
			if len(src.Codes8) != 0 {
				vec.MaskLookup8(mask, src.Codes8, table)
			} else {
				vec.MaskLookup16(mask, src.Codes16, table)
			}
			s.bools = sized(s.bools, vec.BitmapWords(src.Rows))
			vec.BitmapFromMask(s.bools, mask)
			s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Flat, Rows: src.Rows, Valid: src.Valid, Bools: s.bools}
			o := operand{dense: srcOp.dense, computed: true}
			o.cols[vec.KindBool] = &s.dict

			return o, nil
		}
		// Fewer rows than dictionary entries: test only selected rows with one Matcher.
		pm := e.pat.Matcher()
		defer pm.Close()
		s.bools = sized(s.bools, vec.BitmapWords(n))
		clear(s.bools)
		var outValid vec.Bitmap
		validCount := 0
		if src.Valid != nil {
			outValid = s.row.cols[vec.KindBool].UseValid(n)
		}
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if outValid != nil {
				if !src.Valid.Get(r) {
					continue
				}
				outValid.Set(j)
				validCount++
			}
			if pm.Match(src.DictValue(src.Code(r))) {
				s.bools.Set(j)
			}
		}
		if outValid != nil {
			if validCount == 0 {
				return operand{dense: true, computed: true}, nil
			}
			if validCount == n {
				outValid = nil
			}
		}
		s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Flat, Rows: n, Valid: outValid, Bools: s.bools}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindBool] = &s.dict

		return o, nil

	default: // vec.Flat
		if !gather {
			matched := e.pat.AppendMatches(s.remPos[:0], src.Offsets[:n+1], src.Data)
			s.remPos = matched
			if len(matched) == 0 || (src.Valid == nil && len(matched) == n) {
				s.lits[0] = uint64(btoi(len(matched) == n && src.Valid == nil))
				if src.Valid == nil {
					s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: n, Bools: s.lits[:]}
					o := operand{dense: true, computed: true}
					o.cols[vec.KindBool] = &s.dict

					return o, nil
				}
				s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: src.Rows, Valid: src.Valid, Bools: s.lits[:]}
				o := operand{dense: srcOp.dense, computed: true}
				o.cols[vec.KindBool] = &s.dict

				return o, nil
			}
			s.bools = sized(s.bools, vec.BitmapWords(n))
			clear(s.bools)
			for _, r := range matched {
				s.bools.Set(int(r))
			}
			s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Flat, Rows: n, Valid: src.Valid, Bools: s.bools}
			o := operand{dense: srcOp.dense || n != src.Rows, computed: true}
			o.cols[vec.KindBool] = &s.dict

			return o, nil
		}
		pm := e.pat.Matcher()
		defer pm.Close()
		s.bools = sized(s.bools, vec.BitmapWords(n))
		clear(s.bools)
		var outValid vec.Bitmap
		validCount := 0
		if src.Valid != nil {
			outValid = s.row.cols[vec.KindBool].UseValid(n)
		}
		offs, data := src.Offsets, src.Data
		for j, r := range idx[:n] {
			if outValid != nil {
				if !src.Valid.Get(int(r)) {
					continue
				}
				outValid.Set(j)
				validCount++
			}
			if pm.Match(data[offs[r]:offs[r+1]]) {
				s.bools.Set(j)
			}
		}
		if outValid != nil {
			if validCount == 0 {
				return operand{dense: true, computed: true}, nil
			}
			if validCount == n {
				outValid = nil
			}
		}
		s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Flat, Rows: n, Valid: outValid, Bools: s.bools}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindBool] = &s.dict

		return o, nil
	}
}

// memberObjects marks rows that hold a member of the object at e.path as
// holding an object in o.cols[vec.KindVariant], keeping any variant stored at
// e.path itself.
func (w *worker) memberObjects(e *sexpr, o *operand) error {
	existing := o.cols[vec.KindVariant]
	if existing != nil && existing.Valid == nil {
		return nil
	}
	s, rows := &w.outs[e.slot], w.rows
	words := vec.BitmapWords(rows)
	s.bools = sized(s.bools, words)
	have, every := false, false
	for i := 0; i < len(e.members) && !every; i++ {
		m := e.members[i]
		for kind := vec.KindNull; kind <= vec.KindVariant && !every; kind++ {
			if !w.has(m, kind) {
				continue
			}
			var valid vec.Bitmap
			switch {
			case w.shared != nil:
				valid = w.sharedColumn(m, kind).Valid
			case w.ref(m, kind).Count < rows:
				var err error
				if valid, err = w.presence(m, kind); err != nil {
					return err
				}
			}
			switch {
			case valid == nil:
				every = true
			case !have:
				copy(s.bools, valid[:words])
				have = true
			default:
				for wi, word := range valid[:words] {
					s.bools[wi] |= word
				}
			}
		}
	}
	if !every && !have {
		return nil
	}
	if rem := rows & 63; have && rem != 0 {
		s.bools[words-1] &= uint64(1)<<rem - 1
	}
	if existing == nil {
		c := &s.lit
		*c = vec.Column{
			Kind:    vec.KindVariant,
			Layout:  vec.Const,
			Rows:    rows,
			Offsets: append(c.Offsets[:0], 0, uint32(len(emptyObjectBytes))),
			Data:    emptyObjectBytes,
		}
		if !every {
			c.Valid = s.bools
		}
		o.cols[vec.KindVariant] = c

		return nil
	}
	b := &s.row
	b.begin(rows)
	for r := 0; r < rows; r++ {
		if existing.IsValid(r) {
			b.put(r, Value{Kind: vec.KindVariant, Bytes: existing.Bytes(r)})
		} else if every || s.bools.Get(r) {
			b.put(r, Value{Kind: vec.KindVariant, Bytes: emptyObjectBytes})
		}
	}
	res, err := b.finish()
	if err != nil {
		return err
	}
	o.cols[vec.KindVariant] = res.cols[vec.KindVariant]

	return nil
}

// kindOperand computes a function of what kind of value a column holds in
// each row of the block, from which rows hold one and without their values.
func (w *worker) kindOperand(e *sexpr) (operand, error) {
	var o operand
	arg, s, rows := e.args[0], &w.outs[e.slot], w.rows
	s.codes = sized(s.codes, rows)
	codes := s.codes
	clear(codes)
	mark := func(path int, kind, code uint8) error {
		var valid vec.Bitmap
		if w.blockHasRest && path != w.q.restPath && w.q.paths[path] != part.TimePath {
			c, err := w.column(path, vec.Kind(kind))
			if err != nil || c == nil {
				return err
			}
			valid = c.Valid
		} else {
			if !w.has(path, vec.Kind(kind)) {
				return nil
			}
			switch {
			case w.shared != nil:
				valid = w.sharedColumn(path, vec.Kind(kind)).Valid
			case w.ref(path, vec.Kind(kind)).Count < rows:
				var err error
				if valid, err = w.presence(path, vec.Kind(kind)); err != nil {
					return err
				}
			}
		}
		if valid == nil {
			for i := range codes {
				codes[i] = code
			}

			return nil
		}
		for wi, word := range valid {
			for ; word != 0; word &= word - 1 {
				if r := wi<<6 + bits.TrailingZeros64(word); r < rows {
					codes[r] = code
				}
			}
		}

		return nil
	}
	for _, m := range arg.members {
		for kind := uint8(vec.KindNull); kind <= uint8(vec.KindVariant); kind++ {
			if err := mark(m, kind, uint8(vec.KindVariant)); err != nil {
				return o, err
			}
		}
	}
	// A row that holds values of several kinds counts as the lowest.
	for kind := uint8(vec.KindVariant); kind >= uint8(vec.KindNull); kind-- {
		if arg.kinds&kindBit(vec.Kind(kind)) == 0 {
			continue
		}
		if err := mark(arg.path, kind, kind); err != nil {
			return o, err
		}
	}
	c := &s.dict
	mask := sized(s.valid[2], rows)
	s.valid[2] = mask
	want := uint8(KindAny)
	if e.op == OpIsNull {
		want = uint8(vec.KindNull)
	}
	vec.MaskEq8(mask, codes, want)
	s.bools = sized(s.bools, vec.BitmapWords(rows))
	vec.BitmapFromMask(s.bools, mask)
	*c = vec.Column{Kind: vec.KindBool, Rows: rows, Bools: s.bools}
	o.cols[vec.KindBool], o.computed = c, true

	return o, nil
}

// intOperand wraps what evalInt computes for a tree of integers.
func (w *worker) intOperand(e *sexpr, n int, idx []uint32) (operand, error) {
	vals, valid, err := w.evalInt(e, n, idx, 0)
	if err != nil {
		return operand{}, err
	}
	b := &w.outs[e.slot].row
	c := &b.cols[vec.KindInt]
	c.Kind, c.Layout, c.Rows, c.Valid = vec.KindInt, vec.Flat, n, nil
	c.Ints = append(c.Ints[:0], vals[:n]...)
	if valid != nil {
		vec.BitmapFromMask(c.UseValid(n), valid[:n])
	}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindInt] = c

	return o, nil
}

// loneDictionary returns the argument that is a dictionary or constant column
// of strings while every other argument is a constant, or -1. A Dict column
// requires fewer entries than rows; a Const column is accepted for any n > 0.
func loneDictionary(e *sexpr, args []operand, n int) int {
	if n == 0 {
		return -1
	}
	at, constAt := -1, -1
	isStrict := e.isStrict()
	for i := range args {
		if e.args[i].op == OpLiteral {
			continue
		}
		only := args[i].only()
		if isStrict {
			only = args[i].onlyNonNull()
		}
		c := args[i].cols[vec.KindString]
		if only != nil && only.Layout == vec.Const && only.Valid == nil {
			if c != nil && only == c && c.DictLen() > 0 && constAt < 0 {
				constAt = i
			}

			continue
		}
		if only == nil && args[i].empty() {
			continue
		}
		if at >= 0 || c == nil || only != c || c.Layout == vec.Flat || c.DictLen() == 0 ||
			(c.Layout != vec.Const && c.DictLen() >= n) {
			return -1
		}
		at = i
	}
	if at >= 0 {
		return at
	}

	return constAt
}

// overEntries computes e once per entry of the dictionary of argument k and
// maps the outcome to the rows.
func (w *worker) overEntries(e *sexpr, args []operand, k, n int, idx []uint32) (operand, error) {
	isStrict := e.isStrict()
	if isStrict {
		for i := range args {
			if args[i].emptyNonNull() {
				return operand{dense: true, computed: true}, nil
			}
		}
	}
	s := &w.outs[e.slot]
	src, dense := args[k].cols[vec.KindString], args[k].dense
	entries := src.DictLen()
	s.entries = vec.Column{Kind: vec.KindString, Rows: entries, Offsets: src.Offsets, Data: src.Data}
	at := operand{dense: true, computed: args[k].computed}
	at.cols[vec.KindString] = &s.entries
	args[k] = at
	res, err := w.byRow(e, args, entries, nil, &s.ent)
	if err != nil {
		return operand{}, err
	}

	// What the function gives where the column has no value.
	var absent Value
	if src.Valid != nil && !isStrict {
		base := len(w.vals)
		vals := w.values(len(args))
		defer func() { w.vals = w.vals[:base] }()
		for i := range args {
			vals[i] = args[i].at(0)
		}
		if vals[k] = (Value{}); args[k].computed {
			vals[k].Kind = vec.KindNull
		}
		absent, s.buf = w.value(e, vals, s.buf[:0])
		if absent.Bytes != nil {
			s.absent = append(s.absent[:0], absent.Bytes...)
			absent.Bytes = s.absent
		}
	}
	if res.empty() && absent.IsNull() {
		return operand{dense: true, computed: true}, nil
	}
	if src.Layout == vec.Const && absent.IsNull() {
		v := res.at(0)
		if v.IsNull() {
			return operand{dense: true, computed: true}, nil
		}
		rows, outDense := src.Rows, dense
		if src.Valid == nil && idx != nil && !dense {
			rows, outDense = n, true
		}
		c := &s.dict
		*c = vec.Column{Kind: v.Kind, Layout: vec.Const, Rows: rows, Valid: src.Valid}
		switch v.Kind {
		case vec.KindBool:
			s.lits[0] = uint64(btoi(v.Bool))
			c.Bools = s.lits[:]
		case vec.KindInt:
			s.constInt[0] = v.Int
			c.Ints = s.constInt[:]
		case vec.KindFloat:
			s.constFloat[0] = v.Float
			c.Floats = s.constFloat[:]
		case vec.KindString, vec.KindVariant:
			rc := res.cols[v.Kind]
			c.Offsets, c.Data = rc.Offsets[:2], rc.Data
		}
		o := operand{dense: outDense, computed: true}
		o.cols[v.Kind] = c

		return o, nil
	}
	if c := res.cols[vec.KindBool]; c != nil && c.Valid == nil && res.only() == c && absent.IsNull() && src.Layout == vec.Dict {
		firstBit := c.Bools.Get(0)
		same := true
		for code := 1; code < entries; code++ {
			if c.Bools.Get(code) != firstBit {
				same = false

				break
			}
		}
		if same {
			s.lits[0] = uint64(btoi(firstBit))
			rows, outDense := src.Rows, dense
			if src.Valid == nil && idx != nil && !dense {
				rows, outDense = n, true
			}
			s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: rows, Valid: src.Valid, Bools: s.lits[:]}
			o := operand{dense: outDense, computed: true}
			o.cols[vec.KindBool] = &s.dict

			return o, nil
		}
		// The outcome of each entry goes to the rows through their codes.
		table := sized(s.buf, max(entries, 256))
		s.buf = table
		for code := 0; code < entries; code++ {
			table[code] = uint8(0) - uint8(c.Bools[code>>6]>>(uint(code)&63)&1)
		}
		if idx != nil && !dense && n < src.Rows/4 {
			s.bools = sized(s.bools, vec.BitmapWords(n))
			clear(s.bools)
			var outValid vec.Bitmap
			if src.Valid != nil {
				outValid = s.row.cols[vec.KindBool].UseValid(n)
			}
			if len(src.Codes8) != 0 {
				codes := src.Codes8
				for j, r := range idx[:n] {
					if outValid != nil {
						if !src.Valid.Get(int(r)) {
							continue
						}
						outValid.Set(j)
					}
					if table[codes[r]] != 0 {
						s.bools.Set(j)
					}
				}
			} else {
				codes := src.Codes16
				for j, r := range idx[:n] {
					if outValid != nil {
						if !src.Valid.Get(int(r)) {
							continue
						}
						outValid.Set(j)
					}
					if table[codes[r]] != 0 {
						s.bools.Set(j)
					}
				}
			}
			s.dict = vec.Column{Kind: vec.KindBool, Layout: vec.Flat, Rows: n, Valid: outValid, Bools: s.bools}
			o := operand{dense: true, computed: true}
			o.cols[vec.KindBool] = &s.dict

			return o, nil
		}
		mask := sized(s.valid[2], src.Rows)
		s.valid[2] = mask
		if len(src.Codes8) != 0 {
			vec.MaskLookup8(mask, src.Codes8, table)
		} else {
			vec.MaskLookup16(mask, src.Codes16, table)
		}
		s.bools = sized(s.bools, vec.BitmapWords(src.Rows))
		vec.BitmapFromMask(s.bools, mask)
		s.dict = vec.Column{Kind: vec.KindBool, Rows: src.Rows, Valid: src.Valid, Bools: s.bools}
		o := operand{dense: dense, computed: true}
		o.cols[vec.KindBool] = &s.dict

		return o, nil
	}
	if c := res.cols[vec.KindString]; (res.empty() || (c != nil && res.only() == c)) &&
		(absent.IsNull() || absent.Kind == vec.KindString) {
		return w.compactStringDict(s, src, dense, c, !absent.IsNull(), absent.Bytes, n, idx)
	}
	if src.Layout == vec.Dict {
		if c := res.cols[vec.KindInt]; c != nil && res.only() == c &&
			(absent.IsNull() || absent.Kind == vec.KindInt) {
			return gatherDictInts(s, src, dense, c, !absent.IsNull(), absent.Int, n, idx), nil
		}
		if c := res.cols[vec.KindFloat]; c != nil && res.only() == c &&
			(absent.IsNull() || absent.Kind == vec.KindFloat) {
			return gatherDictFloats(s, src, dense, c, !absent.IsNull(), absent.Float, n, idx), nil
		}
	}
	b := &s.row
	b.begin(n)
	for j := 0; j < n; j++ {
		r := j
		if !dense && idx != nil {
			r = int(idx[j])
		}
		switch {
		case !src.IsValid(r):
			b.put(j, absent)
		case src.Layout == vec.Const:
			b.put(j, res.at(0))
		default:
			b.put(j, res.at(src.Code(r)))
		}
	}

	return b.finish()
}

// gatherDictInts gathers per-entry int64 results of a Dict column by code into
// a vec.Const (when all entries share one value) or a dense vec.Flat column.
func gatherDictInts(
	s *scalarOut,
	src *vec.Column,
	dense bool,
	ent *vec.Column,
	absentValid bool,
	absentVal int64,
	n int,
	idx []uint32,
) operand {
	entries := src.DictLen()
	entVals := ent.Ints[:entries]
	if ent.Valid == nil && (src.Valid == nil || !absentValid || absentVal == entVals[0]) {
		first := entVals[0]
		same := true
		for i := 1; i < entries; i++ {
			if entVals[i] != first {
				same = false

				break
			}
		}
		if same {
			s.constInt[0] = first
			if src.Valid == nil || absentValid {
				s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Const, Rows: n, Ints: s.constInt[:]}
				o := operand{dense: true, computed: true}
				o.cols[vec.KindInt] = &s.dict

				return o
			}
			s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Const, Rows: src.Rows, Valid: src.Valid, Ints: s.constInt[:]}
			o := operand{dense: dense, computed: true}
			o.cols[vec.KindInt] = &s.dict

			return o
		}
	}
	dstCol := &s.row.cols[vec.KindInt]
	out := sized(dstCol.Ints, n)
	dstCol.Ints = out
	outValid, empty := gatherDictNumeric(out, dstCol, src, dense, entVals, ent.Valid, absentValid, absentVal, n, idx)
	if empty {
		return operand{dense: true, computed: true}
	}
	s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Valid: outValid, Ints: out}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindInt] = &s.dict

	return o
}

// gatherDictFloats gathers per-entry float64 results of a Dict column by code
// into a vec.Const (when all entries share one bit-identical value) or a dense
// vec.Flat column.
func gatherDictFloats(
	s *scalarOut,
	src *vec.Column,
	dense bool,
	ent *vec.Column,
	absentValid bool,
	absentVal float64,
	n int,
	idx []uint32,
) operand {
	entries := src.DictLen()
	entVals := ent.Floats[:entries]
	firstBits := math.Float64bits(entVals[0])
	if ent.Valid == nil && (src.Valid == nil || !absentValid || math.Float64bits(absentVal) == firstBits) {
		same := true
		for i := 1; i < entries; i++ {
			if math.Float64bits(entVals[i]) != firstBits {
				same = false

				break
			}
		}
		if same {
			s.constFloat[0] = entVals[0]
			if src.Valid == nil || absentValid {
				s.dict = vec.Column{Kind: vec.KindFloat, Layout: vec.Const, Rows: n, Floats: s.constFloat[:]}
				o := operand{dense: true, computed: true}
				o.cols[vec.KindFloat] = &s.dict

				return o
			}
			s.dict = vec.Column{Kind: vec.KindFloat, Layout: vec.Const, Rows: src.Rows, Valid: src.Valid, Floats: s.constFloat[:]}
			o := operand{dense: dense, computed: true}
			o.cols[vec.KindFloat] = &s.dict

			return o
		}
	}
	dstCol := &s.row.cols[vec.KindFloat]
	out := sized(dstCol.Floats, n)
	dstCol.Floats = out
	outValid, empty := gatherDictNumeric(out, dstCol, src, dense, entVals, ent.Valid, absentValid, absentVal, n, idx)
	if empty {
		return operand{dense: true, computed: true}
	}
	s.dict = vec.Column{Kind: vec.KindFloat, Layout: vec.Flat, Rows: n, Valid: outValid, Floats: out}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindFloat] = &s.dict

	return o
}

// gatherDictNumeric fills out[0:n] from entVals indexed by src's dictionary
// codes, returning the output validity bitmap (nil when all rows are valid)
// and whether zero rows produced a value.
func gatherDictNumeric[T int64 | float64](
	out []T,
	dstCol *vec.Column,
	src *vec.Column,
	dense bool,
	entVals []T,
	entValid vec.Bitmap,
	absentValid bool,
	absentVal T,
	n int,
	idx []uint32,
) (outValid vec.Bitmap, empty bool) {
	var zero T
	srcValid := src.Valid != nil
	gather := idx != nil && !dense

	// Fast path: every dictionary entry is valid and absent rows stay null.
	if entValid == nil && !absentValid {
		if len(src.Codes8) != 0 {
			var lut [256]T
			copy(lut[:], entVals)
			codes := src.Codes8
			switch {
			case !gather:
				c := codes[:n]
				i := 0
				for ; i+4 <= n; i += 4 {
					out[i] = lut[c[i]]
					out[i+1] = lut[c[i+1]]
					out[i+2] = lut[c[i+2]]
					out[i+3] = lut[c[i+3]]
				}
				for ; i < n; i++ {
					out[i] = lut[c[i]]
				}

				return src.Valid, false
			case !srcValid:
				sel := idx[:n]
				i := 0
				for ; i+4 <= n; i += 4 {
					out[i] = lut[codes[sel[i]]]
					out[i+1] = lut[codes[sel[i+1]]]
					out[i+2] = lut[codes[sel[i+2]]]
					out[i+3] = lut[codes[sel[i+3]]]
				}
				for ; i < n; i++ {
					out[i] = lut[codes[sel[i]]]
				}

				return nil, false
			default:
				dstValid := dstCol.UseValid(n)
				sv := src.Valid
				validCount := 0
				for j, r := range idx[:n] {
					if sv[r>>6]&(1<<(r&63)) != 0 {
						out[j] = lut[codes[r]]
						dstValid[j>>6] |= 1 << (uint(j) & 63)
						validCount++
					} else {
						out[j] = zero
					}
				}
				if validCount == 0 {
					return nil, true
				}
				if validCount < n {
					return dstValid, false
				}

				return nil, false
			}
		}

		codes := src.Codes16
		switch {
		case !gather && !srcValid:
			c := codes[:n]
			i := 0
			for ; i+4 <= n; i += 4 {
				out[i] = entVals[c[i]]
				out[i+1] = entVals[c[i+1]]
				out[i+2] = entVals[c[i+2]]
				out[i+3] = entVals[c[i+3]]
			}
			for ; i < n; i++ {
				out[i] = entVals[c[i]]
			}

			return nil, false
		case !gather:
			sv := src.Valid
			c := codes[:n]
			for i := 0; i < n; i++ {
				if sv[i>>6]&(1<<(uint(i)&63)) != 0 {
					out[i] = entVals[c[i]]
				} else {
					out[i] = zero
				}
			}

			return src.Valid, false
		case !srcValid:
			sel := idx[:n]
			i := 0
			for ; i+4 <= n; i += 4 {
				out[i] = entVals[codes[sel[i]]]
				out[i+1] = entVals[codes[sel[i+1]]]
				out[i+2] = entVals[codes[sel[i+2]]]
				out[i+3] = entVals[codes[sel[i+3]]]
			}
			for ; i < n; i++ {
				out[i] = entVals[codes[sel[i]]]
			}

			return nil, false
		default:
			dstValid := dstCol.UseValid(n)
			sv := src.Valid
			validCount := 0
			for j, r := range idx[:n] {
				if sv[r>>6]&(1<<(r&63)) != 0 {
					out[j] = entVals[codes[r]]
					dstValid[j>>6] |= 1 << (uint(j) & 63)
					validCount++
				} else {
					out[j] = zero
				}
			}
			if validCount == 0 {
				return nil, true
			}
			if validCount < n {
				return dstValid, false
			}

			return nil, false
		}
	}

	// General path: some entries produced null or absent rows have a value.
	dstValid := dstCol.UseValid(n)
	validCount := 0
	if len(src.Codes8) != 0 {
		var lut [256]T
		var vmap [256]uint8
		for code, v := range entVals {
			if entValid == nil || entValid.Get(code) {
				lut[code] = v
				vmap[code] = 1
			}
		}
		codes := src.Codes8
		if !gather && !srcValid {
			fullWords := n >> 6
			for wi := 0; wi < fullWords; wi++ {
				base := wi << 6
				sc := codes[base : base+64]
				do := out[base : base+64]
				var word uint64
				for k := uint(0); k < 64; k++ {
					c := sc[k]
					do[k] = lut[c]
					word |= uint64(vmap[c]) << k
				}
				dstValid[wi] = word
				validCount += bits.OnesCount64(word)
			}
			if rem := n & 63; rem != 0 {
				base := fullWords << 6
				var word uint64
				for k := uint(0); k < uint(rem); k++ {
					c := codes[base+int(k)]
					out[base+int(k)] = lut[c]
					word |= uint64(vmap[c]) << k
				}
				dstValid[fullWords] = word
				validCount += bits.OnesCount64(word)
			}
		} else {
			for j := 0; j < n; j++ {
				r := j
				if gather {
					r = int(idx[j])
				}
				if srcValid && !src.Valid.Get(r) {
					if absentValid {
						out[j] = absentVal
						dstValid[j>>6] |= 1 << (uint(j) & 63)
						validCount++
					} else {
						out[j] = zero
					}

					continue
				}
				sc := codes[r]
				if vmap[sc] != 0 {
					out[j] = lut[sc]
					dstValid[j>>6] |= 1 << (uint(j) & 63)
					validCount++
				} else {
					out[j] = zero
				}
			}
		}
	} else {
		codes := src.Codes16
		for j := 0; j < n; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				if absentValid {
					out[j] = absentVal
					dstValid[j>>6] |= 1 << (uint(j) & 63)
					validCount++
				} else {
					out[j] = zero
				}

				continue
			}
			sc := int(codes[r])
			if entValid == nil || entValid.Get(sc) {
				out[j] = entVals[sc]
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				out[j] = zero
			}
		}
	}
	if validCount == 0 {
		return nil, true
	}
	if validCount < n {
		return dstValid, false
	}

	return nil, false
}

// pairDictionary returns the indices of two Codes8 dictionary string arguments
// when e is strict, every other argument is a literal or non-null constant, and
// the Cartesian product of their dictionaries fits in Codes8 (< n).
func pairDictionary(e *sexpr, args []operand, n int) (int, int) {
	if n == 0 || !e.isStrict() {
		return -1, -1
	}
	k0, k1 := -1, -1
	for i := range args {
		if e.args[i].op == OpLiteral {
			continue
		}
		only := args[i].onlyNonNull()
		if only == nil {
			return -1, -1
		}
		if only.Layout == vec.Const && only.Valid == nil {
			continue
		}
		c := args[i].cols[vec.KindString]
		if c == nil || only != c || c.Layout != vec.Dict || len(c.Codes8) == 0 || c.DictLen() == 0 {
			return -1, -1
		}
		if k0 < 0 {
			k0 = i
		} else if k1 < 0 {
			k1 = i
		} else {
			return -1, -1
		}
	}
	if k1 < 0 {
		return -1, -1
	}
	d0, d1 := args[k0].cols[vec.KindString], args[k1].cols[vec.KindString]
	prod := d0.DictLen() * d1.DictLen()
	if prod > maxMergedDictEntries || prod >= n {
		return -1, -1
	}

	return k0, k1
}

// overPairEntries evaluates a strict node once per occurring (code0, code1)
// pair of two small Codes8 dictionary arguments and returns vec.Const or
// vec.Dict (Codes8) for string outputs.
func (w *worker) overPairEntries(e *sexpr, args []operand, k0, k1, n int, idx []uint32) (operand, error) {
	for i := range args {
		if args[i].emptyNonNull() {
			return operand{dense: true, computed: true}, nil
		}
	}
	d0, d1 := args[k0].cols[vec.KindString], args[k1].cols[vec.KindString]
	dense0, dense1 := args[k0].dense, args[k1].dense
	codes0, codes1 := d0.Codes8, d1.Codes8
	len1 := d1.DictLen()
	s := &w.outs[e.slot]
	s.codes = sized(s.codes, n)
	outCodes := s.codes

	var seen [maxMergedDictEntries]uint16
	var pair0, pair1 [maxMergedDictEntries]uint8
	numPairs := 0
	var outValid vec.Bitmap

	if d0.Valid == nil && d1.Valid == nil {
		for j := 0; j < n; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			r0, r1 := j, j
			if !dense0 && idx != nil {
				r0 = int(idx[j])
			}
			if !dense1 && idx != nil {
				r1 = int(idx[j])
			}
			c0, c1 := codes0[r0], codes1[r1]
			key := int(c0)*len1 + int(c1)
			slot := seen[key]
			if slot == 0 {
				pair0[numPairs] = c0
				pair1[numPairs] = c1
				numPairs++
				slot = uint16(numPairs)
				seen[key] = slot
			}
			outCodes[j] = uint8(slot - 1)
		}
	} else {
		s.bools = sized(s.bools, vec.BitmapWords(n))
		clear(s.bools)
		outValid = s.bools
		validCount := 0
		for j := 0; j < n; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			r0, r1 := j, j
			if !dense0 && idx != nil {
				r0 = int(idx[j])
			}
			if !dense1 && idx != nil {
				r1 = int(idx[j])
			}
			if (d0.Valid != nil && !d0.Valid.Get(r0)) || (d1.Valid != nil && !d1.Valid.Get(r1)) {
				outCodes[j] = 0

				continue
			}
			c0, c1 := codes0[r0], codes1[r1]
			key := int(c0)*len1 + int(c1)
			slot := seen[key]
			if slot == 0 {
				pair0[numPairs] = c0
				pair1[numPairs] = c1
				numPairs++
				slot = uint16(numPairs)
				seen[key] = slot
			}
			outCodes[j] = uint8(slot - 1)
			outValid.Set(j)
			validCount++
		}
		if validCount == n {
			outValid = nil
		}
	}
	if numPairs == 0 {
		return operand{dense: true, computed: true}, nil
	}

	base := len(w.vals)
	vals := w.values(len(args))
	for i := range args {
		if i != k0 && i != k1 {
			vals[i] = args[i].at(0)
		}
	}
	s.ent.begin(numPairs)
	buf := s.buf
	for p := 0; p < numPairs; p++ {
		if p&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		vals[k0] = Value{Kind: vec.KindString, Bytes: d0.DictValue(int(pair0[p]))}
		vals[k1] = Value{Kind: vec.KindString, Bytes: d1.DictValue(int(pair1[p]))}
		var v Value
		v, buf = w.value(e, vals, buf[:0])
		s.ent.put(p, v)
	}
	s.buf, w.vals = buf, w.vals[:base]
	res, err := s.ent.finish()
	if err != nil {
		return operand{}, err
	}
	if res.empty() {
		return operand{dense: true, computed: true}, nil
	}
	if c := res.cols[vec.KindString]; c != nil && c.Valid == nil && res.only() == c {
		if numPairs == 1 {
			s.dict = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Const,
				Rows:    n,
				Valid:   outValid,
				Offsets: c.Offsets[:2],
				Data:    c.Data,
			}
		} else {
			s.dict = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Dict,
				Rows:    n,
				Valid:   outValid,
				Offsets: c.Offsets,
				Data:    c.Data,
				Codes8:  outCodes,
			}
		}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}
	if numPairs == 1 {
		v := res.at(0)
		if v.IsNull() {
			return operand{dense: true, computed: true}, nil
		}
		c := &s.dict
		*c = vec.Column{Kind: v.Kind, Layout: vec.Const, Rows: n, Valid: outValid}
		switch v.Kind {
		case vec.KindBool:
			s.lits[0] = uint64(btoi(v.Bool))
			c.Bools = s.lits[:]
		case vec.KindInt:
			s.constInt[0] = v.Int
			c.Ints = s.constInt[:]
		case vec.KindFloat:
			s.constFloat[0] = v.Float
			c.Floats = s.constFloat[:]
		case vec.KindString, vec.KindVariant:
			rc := res.cols[v.Kind]
			c.Offsets, c.Data = rc.Offsets[:2], rc.Data
		}
		o := operand{dense: true, computed: true}
		o.cols[v.Kind] = c

		return o, nil
	}
	b := &s.row
	b.begin(n)
	for j := 0; j < n; j++ {
		if j&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		if outValid != nil && !outValid.Get(j) {
			continue
		}
		b.put(j, res.at(int(outCodes[j])))
	}

	return b.finish()
}

// values returns a buffer for the argument values of one row.
func (w *worker) values(n int) []Value {
	w.vals = fit(w.vals, len(w.vals)+n)

	return w.vals[len(w.vals)-n:]
}

// byRow computes e row by row from the values of its arguments.
func (w *worker) byRow(e *sexpr, args []operand, n int, idx []uint32, b *builder) (operand, error) {
	b.begin(n)
	if n == 0 {
		return b.finish()
	}
	s := &w.outs[e.slot]
	base := len(w.vals)
	vals := w.values(len(args))
	// A function that needs every argument skips the rows that an argument
	// with few values does not have.
	var sparse vec.Bitmap
	sparseDense := false
	isStrict := e.isStrict()
	if isStrict {
		for i := range args {
			if args[i].emptyNonNull() {
				w.vals = w.vals[:base]

				return b.finish()
			}
			if c := args[i].onlyNonNull(); c != nil && c.Valid != nil && sparse == nil {
				sparse, sparseDense = c.Valid, args[i].dense
			}
		}
	}
	buf := s.buf
	if !isStrict {
		for j := 0; j < n; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			for i := range args {
				if args[i].dense {
					vals[i] = args[i].at(j)
				} else {
					vals[i] = args[i].at(r)
				}
			}
			var v Value
			v, buf = w.value(e, vals, buf[:0])
			b.put(j, v)
		}
		s.buf, w.vals = buf, w.vals[:base]

		return b.finish()
	}
	if idx == nil && sparse != nil {
		words := vec.BitmapWords(n)
		for wi := 0; wi < words; wi++ {
			if wi&15 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			word := sparse[wi]
			if word == 0 {
				continue
			}
			baseRow := wi << 6
			for ; word != 0; word &= word - 1 {
				j := baseRow + bits.TrailingZeros64(word)
				if j >= n {
					break
				}
				nullArg := false
				for i := range args {
					vals[i] = args[i].at(j)
					if vals[i].IsNull() {
						nullArg = true

						break
					}
				}
				if nullArg {
					continue
				}
				var v Value
				v, buf = w.value(e, vals, buf[:0])
				b.put(j, v)
			}
		}
		s.buf, w.vals = buf, w.vals[:base]

		return b.finish()
	}
	for j := 0; j < n; j++ {
		if j&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		if sparse != nil && ((sparseDense && !sparse.Get(j)) || (!sparseDense && !sparse.Get(r))) {
			continue
		}
		nullArg := false
		for i := range args {
			if args[i].dense {
				vals[i] = args[i].at(j)
			} else {
				vals[i] = args[i].at(r)
			}
			if vals[i].IsNull() {
				nullArg = true

				break
			}
		}
		if nullArg {
			continue
		}
		var v Value
		v, buf = w.value(e, vals, buf[:0])
		b.put(j, v)
	}
	s.buf, w.vals = buf, w.vals[:base]

	return b.finish()
}

// value computes the function of e for the values of its arguments in one
// row.
func (w *worker) value(e *sexpr, vals []Value, buf []byte) (Value, []byte) {
	if e.op == OpLookup {
		return e.lookup.EvalValue(int(e.lookupCol), vals, buf)
	}
	if e.op != OpFunc {
		return scalarValue(e.op, &e.pat, vals, buf)
	}
	if w.fns == nil {
		w.fns = make([]Func, w.q.funcs)
	}
	if w.fns[e.fn] == nil {
		w.fns[e.fn] = e.newFunc()
	}

	return w.fns[e.fn](vals, buf)
}

// numbers is the numbers of an operand for the selected rows: ints or floats,
// one per row, and a mask of the rows that have one, nil when all do.
type numbers struct {
	ints   []int64
	floats []float64
	valid  []uint8
}

// dense reads the numbers of an operand that holds integers or floats but
// not both; ok is false for any other operand.
func (w *worker) dense(o *operand, s *scalarOut, slot, n int, idx []uint32) (num numbers, ok bool) {
	ci, cf := o.cols[vec.KindInt], o.cols[vec.KindFloat]
	if (ci == nil) == (cf == nil) {
		return num, false
	}
	c := ci
	if c == nil {
		c = cf
	}
	if o.dense {
		idx = nil
	}
	if c.Valid != nil {
		num.valid = sized(s.valid[slot], n)
		s.valid[slot] = num.valid
		if idx == nil {
			vec.MaskFromBitmap(num.valid, c.Valid)
		} else {
			for i, r := range idx {
				num.valid[i] = uint8(0) - uint8(c.Valid[r>>6]>>(r&63)&1)
			}
		}
	}
	if ci != nil {
		switch {
		case c.Layout != vec.Const && idx == nil:
			num.ints = c.Ints[:n]
		default:
			num.ints = sized(s.ints[slot], n)
			s.ints[slot] = num.ints
			for i := range num.ints {
				r := i
				if idx != nil {
					r = int(idx[i])
				}
				num.ints[i] = c.Int(r)
			}
		}

		return num, true
	}
	switch {
	case c.Layout != vec.Const && idx == nil:
		num.floats = c.Floats[:n]
	default:
		num.floats = sized(s.floats[slot], n)
		s.floats[slot] = num.floats
		for i := range num.floats {
			r := i
			if idx != nil {
				r = int(idx[i])
			}
			num.floats[i] = c.Float(r)
		}
	}

	return num, true
}

// asFloats returns the numbers as floats.
func (num *numbers) asFloats(s *scalarOut, slot int) []float64 {
	if num.floats != nil {
		return num.floats
	}
	out := sized(s.floats[slot], len(num.ints))
	s.floats[slot] = out
	for i, v := range num.ints {
		out[i] = float64(v)
	}

	return out
}

// boolOnly reports whether o holds no non-boolean values in any row.
func boolOnly(o *operand) bool {
	for k := vec.KindNull; k <= vec.KindVariant; k++ {
		if k != vec.KindBool && o.cols[k] != nil {
			return false
		}
	}

	return true
}

// boolWordAt gathers 64 rows starting at base of an indexed non-dense boolean
// column into known-true (t) and known-false (f) bitmasks.
func boolWordAt(c *vec.Column, idx []uint32, base, end int) (t, f uint64) {
	if c.Layout == vec.Const {
		isTrue := c.Bools.Get(0)
		var vld uint64
		valid := c.Valid
		for j := base; j < end; j++ {
			r := idx[j]
			if valid[r>>6]&(1<<(r&63)) != 0 {
				vld |= 1 << uint(j-base)
			}
		}
		if isTrue {
			return vld, 0
		}

		return 0, vld
	}
	bools, valid := c.Bools, c.Valid
	if valid == nil {
		for j := base; j < end; j++ {
			r := idx[j]
			bit := uint64(1) << uint(j-base)
			if bools[r>>6]&(1<<(r&63)) != 0 {
				t |= bit
			} else {
				f |= bit
			}
		}

		return t, f
	}
	for j := base; j < end; j++ {
		r := idx[j]
		if valid[r>>6]&(1<<(r&63)) == 0 {
			continue
		}
		bit := uint64(1) << uint(j-base)
		if bools[r>>6]&(1<<(r&63)) != 0 {
			t |= bit
		} else {
			f |= bit
		}
	}

	return t, f
}

// loadBoolArg loads the three-valued boolean state of o for n rows into dstT
// (known true) and dstF (known false); dstT and dstF are disjoint and masked
// to n bits.
func loadBoolArg(o *operand, n int, idx []uint32, dstT, dstF []uint64) {
	words := len(dstT)
	c := o.cols[vec.KindBool]
	if c == nil {
		clear(dstT)
		clear(dstF)

		return
	}
	tail := ^uint64(0)
	if rem := uint(n) & 63; rem != 0 {
		tail = (uint64(1) << rem) - 1
	}
	if o.dense {
		idx = nil
	}
	if c.Layout == vec.Const {
		isTrue := c.Bools.Get(0)
		if c.Valid == nil {
			if isTrue {
				for w := 0; w < words; w++ {
					dstT[w] = ^uint64(0)
					dstF[w] = 0
				}
				dstT[words-1] &= tail
			} else {
				for w := 0; w < words; w++ {
					dstT[w] = 0
					dstF[w] = ^uint64(0)
				}
				dstF[words-1] &= tail
			}

			return
		}
		if idx == nil {
			if isTrue {
				copy(dstT, c.Valid[:words])
				dstT[words-1] &= tail
				clear(dstF)
			} else {
				clear(dstT)
				copy(dstF, c.Valid[:words])
				dstF[words-1] &= tail
			}

			return
		}
		for w := 0; w < words; w++ {
			base := w << 6
			dstT[w], dstF[w] = boolWordAt(c, idx, base, min(base+64, n))
		}

		return
	}
	if idx == nil {
		if c.Valid == nil {
			for w := 0; w < words; w++ {
				v := c.Bools[w]
				dstT[w] = v
				dstF[w] = ^v
			}
			dstT[words-1] &= tail
			dstF[words-1] &= tail

			return
		}
		for w := 0; w < words; w++ {
			vld, v := c.Valid[w], c.Bools[w]
			dstT[w] = vld & v
			dstF[w] = vld & ^v
		}
		dstT[words-1] &= tail
		dstF[words-1] &= tail

		return
	}
	for w := 0; w < words; w++ {
		base := w << 6
		dstT[w], dstF[w] = boolWordAt(c, idx, base, min(base+64, n))
	}
}

// combineBoolArg folds o into (accT, accF) for OpAnd (isOr == false) or OpOr
// (isOr == true) under three-valued logic. It returns true when every row is
// settled to the absorbing truth value so remaining arguments can be skipped.
func combineBoolArg(isOr bool, o *operand, n int, idx []uint32, accT, accF []uint64) bool {
	words := len(accT)
	c := o.cols[vec.KindBool]
	if c == nil {
		if isOr {
			clear(accF)
		} else {
			clear(accT)
		}

		return false
	}
	tail := ^uint64(0)
	if rem := uint(n) & 63; rem != 0 {
		tail = (uint64(1) << rem) - 1
	}
	if o.dense {
		idx = nil
	}
	if c.Layout == vec.Const {
		isTrue := c.Bools.Get(0)
		if c.Valid == nil {
			if isTrue == isOr {
				if isOr {
					for w := 0; w < words; w++ {
						accT[w] = ^uint64(0)
						accF[w] = 0
					}
					accT[words-1] &= tail
				} else {
					for w := 0; w < words; w++ {
						accT[w] = 0
						accF[w] = ^uint64(0)
					}
					accF[words-1] &= tail
				}

				return true
			}

			return false
		}
		if idx == nil {
			valid := c.Valid
			switch {
			case isOr && isTrue:
				clear(accF)
				for w := 0; w < words; w++ {
					accT[w] |= valid[w]
				}
				accT[words-1] &= tail
			case isOr:
				for w := 0; w < words; w++ {
					accF[w] &= valid[w]
				}
			case isTrue:
				for w := 0; w < words; w++ {
					accT[w] &= valid[w]
				}
			default:
				clear(accT)
				for w := 0; w < words; w++ {
					accF[w] |= valid[w]
				}
				accF[words-1] &= tail
			}

			return false
		}
		for w := 0; w < words; w++ {
			base := w << 6
			t, f := boolWordAt(c, idx, base, min(base+64, n))
			if isOr {
				accT[w] |= t
				accF[w] &= f
			} else {
				accT[w] &= t
				accF[w] |= f
			}
		}

		return false
	}
	if idx == nil {
		if c.Valid == nil {
			if isOr {
				for w := 0; w < words; w++ {
					v := c.Bools[w]
					accT[w] |= v
					accF[w] &= ^v
				}
				accT[words-1] &= tail
			} else {
				for w := 0; w < words; w++ {
					v := c.Bools[w]
					accT[w] &= v
					accF[w] |= ^v
				}
				accF[words-1] &= tail
			}

			return false
		}
		if isOr {
			for w := 0; w < words; w++ {
				vld, v := c.Valid[w], c.Bools[w]
				accT[w] |= vld & v
				accF[w] &= vld & ^v
			}
			accT[words-1] &= tail
		} else {
			for w := 0; w < words; w++ {
				vld, v := c.Valid[w], c.Bools[w]
				accT[w] &= vld & v
				accF[w] |= vld & ^v
			}
			accF[words-1] &= tail
		}

		return false
	}
	for w := 0; w < words; w++ {
		base := w << 6
		t, f := boolWordAt(c, idx, base, min(base+64, n))
		if isOr {
			accT[w] |= t
			accF[w] &= f
		} else {
			accT[w] &= t
			accF[w] |= f
		}
	}

	return false
}

// eqBoolArg compares (accT, accF) against o for OpEq (ne == false) or OpNe
// (ne == true), leaving the three-valued result in (accT, accF).
func eqBoolArg(ne bool, o *operand, n int, idx []uint32, accT, accF []uint64) {
	words := len(accT)
	c := o.cols[vec.KindBool]
	if o.dense {
		idx = nil
	}
	if c.Layout == vec.Const {
		isTrue := c.Bools.Get(0)
		flip := isTrue == ne
		if c.Valid == nil {
			if flip {
				for w := 0; w < words; w++ {
					accT[w], accF[w] = accF[w], accT[w]
				}
			}

			return
		}
		if idx == nil {
			valid := c.Valid
			if flip {
				for w := 0; w < words; w++ {
					vld := valid[w]
					accT[w], accF[w] = accF[w]&vld, accT[w]&vld
				}
			} else {
				for w := 0; w < words; w++ {
					vld := valid[w]
					accT[w] &= vld
					accF[w] &= vld
				}
			}

			return
		}
		for w := 0; w < words; w++ {
			base := w << 6
			bt, bf := boolWordAt(c, idx, base, min(base+64, n))
			vld := bt | bf
			if flip {
				accT[w], accF[w] = accF[w]&vld, accT[w]&vld
			} else {
				accT[w] &= vld
				accF[w] &= vld
			}
		}

		return
	}
	if idx == nil {
		if c.Valid == nil {
			if ne {
				for w := 0; w < words; w++ {
					at, af, v := accT[w], accF[w], c.Bools[w]
					accT[w] = (at & ^v) | (af & v)
					accF[w] = (at & v) | (af & ^v)
				}
			} else {
				for w := 0; w < words; w++ {
					at, af, v := accT[w], accF[w], c.Bools[w]
					accT[w] = (at & v) | (af & ^v)
					accF[w] = (at & ^v) | (af & v)
				}
			}

			return
		}
		if ne {
			for w := 0; w < words; w++ {
				at, af := accT[w], accF[w]
				vld, v := c.Valid[w], c.Bools[w]
				bt, bf := vld&v, vld&^v
				accT[w] = (at & bf) | (af & bt)
				accF[w] = (at & bt) | (af & bf)
			}
		} else {
			for w := 0; w < words; w++ {
				at, af := accT[w], accF[w]
				vld, v := c.Valid[w], c.Bools[w]
				bt, bf := vld&v, vld&^v
				accT[w] = (at & bt) | (af & bf)
				accF[w] = (at & bf) | (af & bt)
			}
		}

		return
	}
	for w := 0; w < words; w++ {
		base := w << 6
		at, af := accT[w], accF[w]
		bt, bf := boolWordAt(c, idx, base, min(base+64, n))
		if ne {
			accT[w] = (at & bf) | (af & bt)
			accF[w] = (at & bt) | (af & bf)
		} else {
			accT[w] = (at & bt) | (af & bf)
			accF[w] = (at & bf) | (af & bt)
		}
	}
}

// boolean computes three-valued boolean operators (OpAnd, OpOr, OpNot) and
// boolean equality/inequality (OpEq, OpNe) directly on bitmaps; ok is false
// when e is not handled here.
func (w *worker) boolean(e *sexpr, args []operand, n int, idx []uint32) (o operand, ok bool) {
	switch e.op {
	case OpAnd, OpOr, OpNot:
		for i := range args {
			if args[i].cols[vec.KindNull] != nil {
				return o, false
			}
		}
	case OpEq, OpNe:
		if (!boolOnly(&args[0]) && !boolOnly(&args[1])) ||
			args[0].cols[vec.KindNull] != nil || args[1].cols[vec.KindNull] != nil {
			return o, false
		}
		if args[0].cols[vec.KindBool] == nil || args[1].cols[vec.KindBool] == nil {
			return operand{dense: true, computed: true}, true
		}
	default:
		return o, false
	}
	if n == 0 {
		return operand{dense: true, computed: true}, true
	}
	s := &w.outs[e.slot]
	words := vec.BitmapWords(n)
	c := &s.row.cols[vec.KindBool]
	c.Bools = sized(c.Bools, words)
	s.bools = sized(s.bools, words)
	accT, accF := c.Bools, s.bools

	switch e.op {
	case OpNot:
		loadBoolArg(&args[0], n, idx, accF, accT)
	case OpAnd, OpOr:
		isOr := e.op == OpOr
		loadBoolArg(&args[0], n, idx, accT, accF)
		for i := 1; i < len(args); i++ {
			if combineBoolArg(isOr, &args[i], n, idx, accT, accF) {
				break
			}
		}
	case OpEq, OpNe:
		loadBoolArg(&args[0], n, idx, accT, accF)
		eqBoolArg(e.op == OpNe, &args[1], n, idx, accT, accF)
	}

	tail := ^uint64(0)
	if rem := uint(n) & 63; rem != 0 {
		tail = (uint64(1) << rem) - 1
	}
	outVld := c.UseValid(n)
	anyValid, allValid, anyTrue, allTrue := false, true, false, true
	for wi := 0; wi < words; wi++ {
		mask := ^uint64(0)
		if wi == words-1 {
			mask = tail
		}
		t, f := accT[wi]&mask, accF[wi]&mask
		accT[wi] = t
		vld := t | f
		outVld[wi] = vld
		if vld != 0 {
			anyValid = true
		}
		if vld != mask {
			allValid = false
		}
		if t != 0 {
			anyTrue = true
		}
		if t != mask {
			allTrue = false
		}
	}
	o = operand{dense: true, computed: true}
	if !anyValid {
		return o, true
	}
	if allValid && (allTrue || !anyTrue) {
		lc := &s.lit
		s.lits[0] = uint64(btoi(allTrue))
		*lc = vec.Column{Kind: vec.KindBool, Layout: vec.Const, Rows: n, Bools: s.lits[:]}
		o.cols[vec.KindBool] = lc

		return o, true
	}
	c.Kind, c.Layout, c.Rows = vec.KindBool, vec.Flat, n
	if allValid {
		c.Valid = nil
	} else {
		c.Valid = outVld
	}
	o.cols[vec.KindBool] = c

	return o, true
}

// numeric computes arithmetic and comparisons of operands that each hold
// numbers of one kind; ok is false when it does not apply.
func (w *worker) numeric(e *sexpr, args []operand, n int, idx []uint32) (o operand, ok bool) {
	if e.op == OpNeg {
		if args[0].cols[vec.KindString] != nil {
			return o, false
		}
		s := &w.outs[e.slot]
		a, okA := w.dense(&args[0], s, 0, n, idx)
		if !okA {
			return o, false
		}
		bld := &s.row
		bld.begin(n)
		var c *vec.Column
		if a.ints != nil {
			c = &bld.cols[vec.KindInt]
			c.Kind, c.Layout, c.Rows, c.Valid = vec.KindInt, vec.Flat, n, nil
			c.Ints = sized(c.Ints, n)
			x, z := a.ints[:n], c.Ints[:n]
			for i := range z {
				z[i] = -x[i]
			}
		} else {
			c = &bld.cols[vec.KindFloat]
			c.Kind, c.Layout, c.Rows, c.Valid = vec.KindFloat, vec.Flat, n, nil
			c.Floats = sized(c.Floats, n)
			x, z := a.floats[:n], c.Floats[:n]
			for i := range z {
				z[i] = -x[i]
			}
		}
		if a.valid != nil {
			vec.BitmapFromMask(c.UseValid(n), a.valid)
			if c.Valid.Count() == n {
				c.Valid = nil
			}
		}
		o.dense, o.computed = true, true
		if c.Valid == nil || c.Valid.Count() > 0 {
			o.cols[c.Kind] = c
		}

		return o, true
	}
	compare := false
	switch e.op {
	case OpAdd, OpSub, OpMul, OpDiv, OpBin:
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		compare = true
	default:
		return o, false
	}
	// Strings are joined, compared as strings or read as numbers value by
	// value.
	if args[0].cols[vec.KindString] != nil || args[1].cols[vec.KindString] != nil {
		return o, false
	}
	if e.op == OpAdd && !e.memoize {
		if ci0 := args[0].cols[vec.KindInt]; ci0 != nil && args[0].onlyNonNull() == ci0 &&
			ci0.Layout == vec.Const && ci0.Valid == nil && ci0.Ints[0] == 0 {
			if ci1 := args[1].cols[vec.KindInt]; ci1 != nil && args[1].onlyNonNull() == ci1 {
				res := operand{dense: args[1].dense, computed: true}
				res.cols[vec.KindInt] = ci1

				return res, true
			}
		}
		if ci1 := args[1].cols[vec.KindInt]; ci1 != nil && args[1].onlyNonNull() == ci1 &&
			ci1.Layout == vec.Const && ci1.Valid == nil && ci1.Ints[0] == 0 {
			if ci0 := args[0].cols[vec.KindInt]; ci0 != nil && args[0].onlyNonNull() == ci0 {
				res := operand{dense: args[0].dense, computed: true}
				res.cols[vec.KindInt] = ci0

				return res, true
			}
		}
	}
	s := &w.outs[e.slot]
	a, okA := w.dense(&args[0], s, 0, n, idx)
	b, okB := w.dense(&args[1], s, 1, n, idx)
	if !okA || !okB {
		return o, false
	}
	valid := a.valid
	switch {
	case a.valid != nil && b.valid != nil:
		valid = sized(s.valid[2], n)
		s.valid[2] = valid
		vec.MaskAnd(valid, a.valid, b.valid)
	case a.valid == nil:
		valid = b.valid
	}
	// own returns valid as a mask to clear rows of; every mask an operand
	// came with is a buffer of this node.
	own := func() []uint8 {
		if valid == nil {
			valid = sized(s.valid[2], n)
			s.valid[2] = valid
			for i := range valid {
				valid[i] = 0xFF
			}
		}

		return valid
	}
	bld := &s.row
	bld.begin(n)
	out := func(kind vec.Kind) *vec.Column {
		c := &bld.cols[kind]
		c.Kind, c.Layout, c.Rows, c.Valid = kind, vec.Flat, n, nil

		return c
	}
	var c *vec.Column
	switch {
	case compare:
		c = out(vec.KindBool)
		mask := sized(s.buf, n)
		s.buf = mask
		switch {
		case a.ints != nil && b.ints != nil:
			compareInts(mask, e.op, a.ints, b.ints)
		case a.ints != nil:
			compareIntFloats(mask, own, e.op, a.ints, b.asFloats(s, 1))
		case b.ints != nil:
			compareIntFloats(mask, own, flip(e.op), b.ints, a.asFloats(s, 0))
		default:
			x, y := a.asFloats(s, 0), b.asFloats(s, 1)
			compareFloats(mask, e.op, x, y)
			// A NaN compares with nothing.
			for i := range mask {
				if x[i] != x[i] || y[i] != y[i] {
					own()[i] = 0
				}
			}
		}
		c.Bools = sized(c.Bools, vec.BitmapWords(n))
		vec.BitmapFromMask(c.Bools, mask)
	case a.ints != nil && b.ints != nil:
		c = out(vec.KindInt)
		c.Ints = sized(c.Ints, n)
		x, y, z := a.ints, b.ints, c.Ints
		switch e.op {
		case OpAdd:
			for i := range z {
				z[i] = x[i] + y[i]
			}
		case OpSub:
			for i := range z {
				z[i] = x[i] - y[i]
			}
		case OpMul:
			for i := range z {
				z[i] = x[i] * y[i]
			}
		case OpDiv:
			for i := range z {
				switch d := y[i]; d {
				case 0:
					z[i], own()[i] = 0, 0
				case -1:
					z[i] = -x[i]
				default:
					z[i] = x[i] / d
				}
			}
		default:
			if e.bin.d > 0 && b.valid == nil {
				e.bin.floorSlice(z, x[:len(z)])
			} else {
				for i := range z {
					if d := y[i]; d > 0 {
						z[i] = floorTo(x[i], d)
					} else {
						z[i], own()[i] = 0, 0
					}
				}
			}
		}
	default:
		c = out(vec.KindFloat)
		c.Floats = sized(c.Floats, n)
		x, y, z := a.asFloats(s, 0), b.asFloats(s, 1), c.Floats
		switch e.op {
		case OpAdd:
			for i := range z {
				z[i] = x[i] + y[i]
			}
		case OpSub:
			for i := range z {
				z[i] = x[i] - y[i]
			}
		case OpMul:
			for i := range z {
				z[i] = x[i] * y[i]
			}
		case OpDiv:
			for i := range z {
				if y[i] == 0 {
					z[i], own()[i] = 0, 0
				} else {
					z[i] = x[i] / y[i]
				}
			}
		default:
			for i := range z {
				if y[i] > 0 {
					z[i] = math.Floor(x[i]/y[i]) * y[i]
				} else {
					z[i], own()[i] = 0, 0
				}
			}
		}
	}
	if valid != nil {
		vec.BitmapFromMask(c.UseValid(n), valid)
		if c.Valid.Count() == n {
			c.Valid = nil
		}
	}
	o.dense, o.computed = true, true
	if c.Valid == nil || c.Valid.Count() > 0 {
		o.cols[c.Kind] = c
	}

	return o, true
}

// compareInts sets mask where the comparison op holds between x and y, with
// one loop per comparison: a greater-than is the less-than of the swapped
// arguments, and an inequality the opposite of an equality.
func compareInts(mask []uint8, op Op, x, y []int64) {
	switch op {
	case OpGt:
		x, y, op = y, x, OpLt
	case OpGe:
		x, y, op = y, x, OpLe
	}
	x, y = x[:len(mask)], y[:len(mask)]
	switch op {
	case OpLt:
		for i := range mask {
			var m uint8
			if x[i] < y[i] {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpLe:
		for i := range mask {
			var m uint8
			if x[i] <= y[i] {
				m = 0xFF
			}
			mask[i] = m
		}
	default:
		for i := range mask {
			var m uint8
			if x[i] == y[i] {
				m = 0xFF
			}
			mask[i] = m
		}
		if op == OpNe {
			vec.MaskNot(mask, mask)
		}
	}
}

// compareFloats is compareInts for floats; a NaN equals nothing and is
// neither below nor above anything.
func compareFloats(mask []uint8, op Op, x, y []float64) {
	switch op {
	case OpGt:
		x, y, op = y, x, OpLt
	case OpGe:
		x, y, op = y, x, OpLe
	}
	x, y = x[:len(mask)], y[:len(mask)]
	switch op {
	case OpLt:
		for i := range mask {
			var m uint8
			if x[i] < y[i] {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpLe:
		for i := range mask {
			var m uint8
			if x[i] <= y[i] {
				m = 0xFF
			}
			mask[i] = m
		}
	default:
		for i := range mask {
			var m uint8
			if x[i] == y[i] {
				m = 0xFF
			}
			mask[i] = m
		}
		if op == OpNe {
			vec.MaskNot(mask, mask)
		}
	}
}

// compareIntFloats sets mask where ints[i] op floats[i] holds under exact
// mathematical comparison, clearing validity on NaN elements.
func compareIntFloats(mask []uint8, own func() []uint8, op Op, ints []int64, floats []float64) {
	ints = ints[:len(mask)]
	floats = floats[:len(mask)]
	switch op {
	case OpEq:
		for i := range mask {
			f := floats[i]
			if f != f {
				mask[i], own()[i] = 0, 0
				continue
			}
			var m uint8
			if compareIntFloat(ints[i], f) == 0 {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpNe:
		for i := range mask {
			f := floats[i]
			if f != f {
				mask[i], own()[i] = 0, 0
				continue
			}
			var m uint8
			if compareIntFloat(ints[i], f) != 0 {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpLt:
		for i := range mask {
			f := floats[i]
			if f != f {
				mask[i], own()[i] = 0, 0
				continue
			}
			var m uint8
			if compareIntFloat(ints[i], f) < 0 {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpLe:
		for i := range mask {
			f := floats[i]
			if f != f {
				mask[i], own()[i] = 0, 0
				continue
			}
			var m uint8
			if compareIntFloat(ints[i], f) <= 0 {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpGt:
		for i := range mask {
			f := floats[i]
			if f != f {
				mask[i], own()[i] = 0, 0
				continue
			}
			var m uint8
			if compareIntFloat(ints[i], f) > 0 {
				m = 0xFF
			}
			mask[i] = m
		}
	default: // OpGe
		for i := range mask {
			f := floats[i]
			if f != f {
				mask[i], own()[i] = 0, 0
				continue
			}
			var m uint8
			if compareIntFloat(ints[i], f) >= 0 {
				m = 0xFF
			}
			mask[i] = m
		}
	}
}

// compareFloatsTo sets mask where the comparison op holds between each of x
// and y.
func compareFloatsTo(mask []uint8, op Op, x []float64, y float64) {
	x = x[:len(mask)]
	switch op {
	case OpLt:
		for i := range mask {
			var m uint8
			if x[i] < y {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpLe:
		for i := range mask {
			var m uint8
			if x[i] <= y {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpGt:
		for i := range mask {
			var m uint8
			if x[i] > y {
				m = 0xFF
			}
			mask[i] = m
		}
	case OpGe:
		for i := range mask {
			var m uint8
			if x[i] >= y {
				m = 0xFF
			}
			mask[i] = m
		}
	default:
		for i := range mask {
			var m uint8
			if x[i] == y {
				m = 0xFF
			}
			mask[i] = m
		}
		if op == OpNe {
			vec.MaskNot(mask, mask)
		}
	}
}

const (
	// maxMergedDictEntries is the Codes8 dictionary limit for branchMerger.
	maxMergedDictEntries = 256
	// maxSparseFlatDictRows bounds how many rows of a Flat string branch
	// branchMerger will intern into a dictionary before falling back to Flat.
	maxSparseFlatDictRows = 64
	// mergeHashSize is the open-addressed table size for branchMerger (>8 entries).
	mergeHashSize = 512
)

type mergeMode uint8

const (
	mergeInit mergeMode = iota
	mergeDict
	mergeFlat
)

// branchMerger combines non-overlapping row batches from OpIf, OpCase, or
// OpCoalesce branches. String branches from Const, Dict, and sparse (<= 64 row)
// Flat inputs stay in a vec.Const (1 entry) or vec.Dict (Codes8, <= 256
// entries) column; other kinds or larger dictionaries fall back to vec.Flat
// with out-of-order string/variant staging so builder.put receives monotonic
// row indices.
type branchMerger struct {
	n          int
	mode       mergeMode
	written    int
	long       bool
	htReady    bool
	stageInit  bool
	stageCount int

	// Dictionary mode buffers.
	dictData []byte
	dictOffs []uint32
	codes    []uint8
	valid    vec.Bitmap
	ht       []uint16

	// Flat fallback staging for out-of-order string and variant values.
	stageData []byte
	stageOff  []uint32
	stageLen  []uint32
	stageKind []uint8
}

func (m *branchMerger) empty() {
	m.dictData, m.dictOffs, m.codes, m.valid, m.ht = m.dictData[:0], m.dictOffs[:0], m.codes[:0], m.valid[:0], m.ht[:0]
	m.stageData, m.stageOff, m.stageLen, m.stageKind = m.stageData[:0], m.stageOff[:0], m.stageLen[:0], m.stageKind[:0]
}

func (m *branchMerger) held() int {
	return used(m.dictData) + 4*used(m.dictOffs) + used(m.codes) + 8*used(m.valid) + 2*used(m.ht) +
		used(m.stageData) + 4*used(m.stageOff) + 4*used(m.stageLen) + used(m.stageKind)
}

func (m *branchMerger) begin(n int) {
	m.n, m.mode, m.written, m.long, m.htReady, m.stageInit, m.stageCount = n, mergeInit, 0, false, false, false, 0
}

func (m *branchMerger) initDict() {
	m.mode = mergeDict
	m.dictData = m.dictData[:0]
	m.dictOffs = append(m.dictOffs[:0], 0)
	m.codes = sized(m.codes, m.n)
	// aggWorker.histogram subtracts missing rows from hist[0], so unwritten
	// (null) rows must hold code 0.
	clear(m.codes)
	m.valid = sized(m.valid, vec.BitmapWords(m.n))
	clear(m.valid)
}

func (m *branchMerger) initFlat(b *builder) {
	m.mode = mergeFlat
	b.begin(m.n)
}

func (m *branchMerger) initStage() {
	if m.stageInit {
		return
	}
	m.stageInit = true
	m.stageData = m.stageData[:0]
	m.stageOff = sized(m.stageOff, m.n)
	m.stageLen = sized(m.stageLen, m.n)
	m.stageKind = sized(m.stageKind, m.n)
	clear(m.stageKind)
}

// intern returns the dictionary code of v, inserting it if room remains within
// maxMergedDictEntries. Returns (0, false) on dictionary overflow or when
// dictData would exceed 4 GiB (in which case m.long is set).
func (m *branchMerger) intern(v []byte) (uint8, bool) {
	dictLen := len(m.dictOffs) - 1
	if dictLen <= 8 {
		for i := 0; i < dictLen; i++ {
			if string(m.dictData[m.dictOffs[i]:m.dictOffs[i+1]]) == string(v) {
				return uint8(i), true
			}
		}
		if uint64(len(m.dictData))+uint64(len(v)) > math.MaxUint32 {
			m.long = true

			return 0, false
		}
		m.dictData = append(m.dictData, v...)
		m.dictOffs = append(m.dictOffs, uint32(len(m.dictData)))

		return uint8(dictLen), true
	}
	if !m.htReady {
		m.ht = sized(m.ht, mergeHashSize)
		clear(m.ht)
		m.htReady = true
		for i := 0; i < dictLen; i++ {
			e := m.dictData[m.dictOffs[i]:m.dictOffs[i+1]]
			slot := int(vec.Hash(e)) & (mergeHashSize - 1)
			for m.ht[slot] != 0 {
				slot = (slot + 1) & (mergeHashSize - 1)
			}
			m.ht[slot] = uint16(i + 1)
		}
	}
	slot := int(vec.Hash(v)) & (mergeHashSize - 1)
	for {
		entry := m.ht[slot]
		if entry == 0 {
			if dictLen >= maxMergedDictEntries {
				return 0, false
			}
			if uint64(len(m.dictData))+uint64(len(v)) > math.MaxUint32 {
				m.long = true

				return 0, false
			}
			m.dictData = append(m.dictData, v...)
			m.dictOffs = append(m.dictOffs, uint32(len(m.dictData)))
			m.ht[slot] = uint16(dictLen + 1)

			return uint8(dictLen), true
		}
		code := int(entry - 1)
		if string(m.dictData[m.dictOffs[code]:m.dictOffs[code+1]]) == string(v) {
			return uint8(code), true
		}
		slot = (slot + 1) & (mergeHashSize - 1)
	}
}

func (m *branchMerger) spillDictToFlat(b *builder) {
	m.initFlat(b)
	if m.written == 0 {
		return
	}
	m.initStage()
	m.stageData = append(m.stageData, m.dictData...)
	words := vec.BitmapWords(m.n)
	for wi := 0; wi < words; wi++ {
		word := m.valid[wi]
		if word == 0 {
			continue
		}
		baseRow := wi << 6
		for ; word != 0; word &= word - 1 {
			j := baseRow + bits.TrailingZeros64(word)
			code := int(m.codes[j])
			off := m.dictOffs[code]
			m.stageKind[j] = uint8(vec.KindString)
			m.stageOff[j] = off
			m.stageLen[j] = m.dictOffs[code+1] - off
			m.stageCount++
		}
	}
}

func sliceFrom(s []uint32, i int) []uint32 {
	if s == nil {
		return nil
	}

	return s[i:]
}

func (m *branchMerger) stageBytes(pos uint32, k vec.Kind, v []byte) bool {
	if uint64(len(m.stageData))+uint64(len(v)) > math.MaxUint32 {
		m.long = true

		return false
	}
	off := uint32(len(m.stageData))
	m.stageData = append(m.stageData, v...)
	m.stageKind[pos] = uint8(k)
	m.stageOff[pos] = off
	m.stageLen[pos] = uint32(len(v))
	m.stageCount++

	return true
}

// add merges a batch of rows whose output positions are dstPos and whose source
// row indices in val are srcIdx (or 0..len(dstPos)-1 when srcIdx is nil).
func (m *branchMerger) add(b *builder, dstPos, srcIdx []uint32, val operand) {
	if len(dstPos) == 0 || m.long || val.emptyNonNull() {
		return
	}
	if m.mode == mergeFlat {
		m.addFlat(b, dstPos, srcIdx, 0, val)

		return
	}
	c := val.cols[vec.KindString]
	canDict := c != nil && val.onlyNonNull() == c &&
		(c.Layout == vec.Const || c.Layout == vec.Dict || len(dstPos) <= maxSparseFlatDictRows)
	if !canDict {
		if m.mode == mergeDict {
			m.spillDictToFlat(b)
		} else {
			m.initFlat(b)
		}
		m.addFlat(b, dstPos, srcIdx, 0, val)

		return
	}
	if m.mode == mergeInit {
		m.initDict()
	}
	switch c.Layout {
	case vec.Const:
		if c.Valid == nil {
			code, ok := m.intern(c.DictValue(0))
			if !ok {
				if m.long {
					return
				}
				m.spillDictToFlat(b)
				m.addFlat(b, dstPos, srcIdx, 0, val)

				return
			}
			outCodes, valid := m.codes, m.valid
			for _, pos := range dstPos {
				outCodes[pos] = code
				valid[pos>>6] |= 1 << (pos & 63)
			}
			m.written += len(dstPos)

			return
		}
		interned := false
		var code uint8
		outCodes, valid := m.codes, m.valid
		written := 0
		for t, pos := range dstPos {
			r := t
			if srcIdx != nil {
				r = int(srcIdx[t])
			}
			if !c.Valid.Get(r) {
				continue
			}
			if !interned {
				var ok bool
				code, ok = m.intern(c.DictValue(0))
				if !ok {
					if m.long {
						return
					}
					m.written += written
					m.spillDictToFlat(b)
					m.addFlat(b, dstPos[t:], sliceFrom(srcIdx, t), t, val)

					return
				}
				interned = true
			}
			outCodes[pos] = code
			valid[pos>>6] |= 1 << (pos & 63)
			written++
		}
		m.written += written
	case vec.Dict:
		if len(c.Codes8) != 0 {
			var remap [256]uint16
			codes := c.Codes8
			outCodes, valid := m.codes, m.valid
			if c.Valid == nil {
				if srcIdx == nil {
					for t, pos := range dstPos {
						sc := codes[t]
						dst := remap[sc]
						if dst == 0 {
							code, ok := m.intern(c.DictValue(int(sc)))
							if !ok {
								if m.long {
									return
								}
								m.written += t
								m.spillDictToFlat(b)
								m.addFlat(b, dstPos[t:], nil, t, val)

								return
							}
							dst = uint16(code) + 1
							remap[sc] = dst
						}
						outCodes[pos] = uint8(dst - 1)
						valid[pos>>6] |= 1 << (pos & 63)
					}
				} else {
					srcIdx = srcIdx[:len(dstPos)]
					for t, pos := range dstPos {
						sc := codes[srcIdx[t]]
						dst := remap[sc]
						if dst == 0 {
							code, ok := m.intern(c.DictValue(int(sc)))
							if !ok {
								if m.long {
									return
								}
								m.written += t
								m.spillDictToFlat(b)
								m.addFlat(b, dstPos[t:], srcIdx[t:], t, val)

								return
							}
							dst = uint16(code) + 1
							remap[sc] = dst
						}
						outCodes[pos] = uint8(dst - 1)
						valid[pos>>6] |= 1 << (pos & 63)
					}
				}
				m.written += len(dstPos)

				return
			}
			cValid := c.Valid
			written := 0
			for t, pos := range dstPos {
				r := t
				if srcIdx != nil {
					r = int(srcIdx[t])
				}
				if cValid[r>>6]&(1<<(uint(r)&63)) == 0 {
					continue
				}
				sc := codes[r]
				dst := remap[sc]
				if dst == 0 {
					code, ok := m.intern(c.DictValue(int(sc)))
					if !ok {
						if m.long {
							return
						}
						m.written += written
						m.spillDictToFlat(b)
						m.addFlat(b, dstPos[t:], sliceFrom(srcIdx, t), t, val)

						return
					}
					dst = uint16(code) + 1
					remap[sc] = dst
				}
				outCodes[pos] = uint8(dst - 1)
				valid[pos>>6] |= 1 << (pos & 63)
				written++
			}
			m.written += written

			return
		}
		codes := c.Codes16
		for t, pos := range dstPos {
			r := t
			if srcIdx != nil {
				r = int(srcIdx[t])
			}
			if c.Valid != nil && !c.Valid.Get(r) {
				continue
			}
			code, ok := m.intern(c.DictValue(int(codes[r])))
			if !ok {
				if m.long {
					return
				}
				m.spillDictToFlat(b)
				m.addFlat(b, dstPos[t:], sliceFrom(srcIdx, t), t, val)

				return
			}
			m.codes[pos] = code
			m.valid.Set(int(pos))
			m.written++
		}
	default:
		for t, pos := range dstPos {
			r := t
			if srcIdx != nil {
				r = int(srcIdx[t])
			}
			if c.Valid != nil && !c.Valid.Get(r) {
				continue
			}
			code, ok := m.intern(c.Data[c.Offsets[r]:c.Offsets[r+1]])
			if !ok {
				if m.long {
					return
				}
				m.spillDictToFlat(b)
				m.addFlat(b, dstPos[t:], sliceFrom(srcIdx, t), t, val)

				return
			}
			m.codes[pos] = code
			m.valid.Set(int(pos))
			m.written++
		}
	}
}

func (m *branchMerger) spillBuilderToStage(b *builder) {
	if m.stageInit {
		return
	}
	m.initStage()
	for _, k := range [2]vec.Kind{vec.KindString, vec.KindVariant} {
		if b.count[k] == 0 {
			continue
		}
		c := &b.cols[k]
		base := uint32(len(m.stageData))
		if uint64(base)+uint64(len(c.Data)) > math.MaxUint32 {
			m.long = true

			return
		}
		c.Offsets[b.filled[k]] = uint32(len(c.Data))
		m.stageData = append(m.stageData, c.Data...)
		for j := 0; j < b.filled[k]; j++ {
			if c.Valid.Get(j) {
				off := c.Offsets[j]
				m.stageKind[j] = uint8(k)
				m.stageOff[j] = base + off
				m.stageLen[j] = c.Offsets[j+1] - off
				m.stageCount++
			}
		}
		b.count[k], b.filled[k] = 0, 0
	}
}

func (m *branchMerger) addFlat(b *builder, dstPos, srcIdx []uint32, srcBase int, val operand) {
	if c := val.onlyNonNull(); c != nil {
		switch c.Kind {
		case vec.KindInt:
			for t, pos := range dstPos {
				r := srcBase + t
				if srcIdx != nil {
					r = int(srcIdx[t])
				}
				if c.Valid != nil && !c.Valid.Get(r) {
					continue
				}
				b.put(int(pos), Value{Kind: vec.KindInt, Int: c.Int(r)})
			}
		case vec.KindFloat:
			for t, pos := range dstPos {
				r := srcBase + t
				if srcIdx != nil {
					r = int(srcIdx[t])
				}
				if c.Valid != nil && !c.Valid.Get(r) {
					continue
				}
				b.put(int(pos), Value{Kind: vec.KindFloat, Float: c.Float(r)})
			}
		case vec.KindBool:
			for t, pos := range dstPos {
				r := srcBase + t
				if srcIdx != nil {
					r = int(srcIdx[t])
				}
				if c.Valid != nil && !c.Valid.Get(r) {
					continue
				}
				b.put(int(pos), Value{Kind: vec.KindBool, Bool: c.Bool(r)})
			}
		case vec.KindString, vec.KindVariant:
			if !m.stageInit && int(dstPos[0]) >= b.filled[c.Kind] {
				for t, pos := range dstPos {
					r := srcBase + t
					if srcIdx != nil {
						r = int(srcIdx[t])
					}
					if c.Valid != nil && !c.Valid.Get(r) {
						continue
					}
					b.put(int(pos), Value{Kind: c.Kind, Bytes: c.Bytes(r)})
					if b.long {
						m.long = true

						return
					}
				}

				return
			}
			m.spillBuilderToStage(b)
			if m.long {
				return
			}
			if c.Layout == vec.Const {
				v := c.DictValue(0)
				var off, vlen uint32
				copied := false
				for t, pos := range dstPos {
					r := srcBase + t
					if srcIdx != nil {
						r = int(srcIdx[t])
					}
					if c.Valid != nil && !c.Valid.Get(r) {
						continue
					}
					if !copied {
						if uint64(len(m.stageData))+uint64(len(v)) > math.MaxUint32 {
							m.long = true

							return
						}
						off = uint32(len(m.stageData))
						vlen = uint32(len(v))
						m.stageData = append(m.stageData, v...)
						copied = true
					}
					m.stageKind[pos] = uint8(c.Kind)
					m.stageOff[pos] = off
					m.stageLen[pos] = vlen
					m.stageCount++
				}

				return
			}
			for t, pos := range dstPos {
				r := srcBase + t
				if srcIdx != nil {
					r = int(srcIdx[t])
				}
				if c.Valid != nil && !c.Valid.Get(r) {
					continue
				}
				if !m.stageBytes(pos, c.Kind, c.Bytes(r)) {
					return
				}
			}
		}

		return
	}
	for t, pos := range dstPos {
		r := srcBase + t
		if srcIdx != nil {
			r = int(srcIdx[t])
		}
		v := val.at(r)
		if v.IsNull() {
			continue
		}
		if v.Kind == vec.KindString || v.Kind == vec.KindVariant {
			if !m.stageInit && int(pos) >= b.filled[v.Kind] {
				b.put(int(pos), v)
				if b.long {
					m.long = true

					return
				}

				continue
			}
			m.spillBuilderToStage(b)
			if m.long || !m.stageBytes(pos, v.Kind, v.Bytes) {
				return
			}
		} else {
			b.put(int(pos), v)
		}
	}
}

func (m *branchMerger) finish(b *builder, dictCol *vec.Column) (operand, error) {
	if m.long {
		return operand{}, errComputedStrings
	}
	switch m.mode {
	case mergeInit:
		return operand{dense: true, computed: true}, nil
	case mergeDict:
		if m.written == 0 {
			return operand{dense: true, computed: true}, nil
		}
		var valid vec.Bitmap
		if m.written < m.n {
			valid = m.valid
		}
		dictLen := len(m.dictOffs) - 1
		if dictLen == 1 {
			*dictCol = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Const,
				Rows:    m.n,
				Valid:   valid,
				Offsets: m.dictOffs[:2],
				Data:    m.dictData,
			}
		} else {
			*dictCol = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Dict,
				Rows:    m.n,
				Valid:   valid,
				Offsets: m.dictOffs,
				Data:    m.dictData,
				Codes8:  m.codes[:m.n],
			}
		}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindString] = dictCol

		return o, nil
	default:
		if m.stageCount > 0 {
			for j := 0; j < m.n; j++ {
				if k := vec.Kind(m.stageKind[j]); k != 0 {
					off := m.stageOff[j]
					b.put(j, Value{Kind: k, Bytes: m.stageData[off : off+m.stageLen[j]]})
					if b.long {
						break
					}
				}
			}
		}

		return b.finish()
	}
}

// evalSub evaluates e on a narrowed sub-selection subIdx under a fresh lexical
// selection generation so memo caches never alias reused subIdx buffers while
// preserving the caller's selection generation on return.
func (w *worker) evalSub(e *sexpr, subIdx []uint32) (operand, error) {
	saved := w.selGen
	w.nextSelGen++
	w.selGen = w.nextSelGen
	o, err := w.operand(e, len(subIdx), subIdx)
	w.selGen = saved

	return o, err
}

// buildSubIdx maps output positions pos into block row indices, reusing pos
// directly when idx is nil.
func buildSubIdx(buf *[]uint32, pos, idx []uint32) []uint32 {
	if idx == nil {
		return pos
	}
	out := sized(*buf, len(pos))
	for i, p := range pos {
		out[i] = idx[p]
	}
	*buf = out

	return out
}

// finishSingleBranch normalizes an operand that covers all n rows from a
// single chosen branch as a computed output (null rather than missing).
func finishSingleBranch(o operand) operand {
	o.cols[vec.KindNull] = nil
	o.computed = true
	if o.empty() {
		o.dense = true
	}

	return o
}

// boolTrueWord returns the 64-bit mask of rows in word wi that are valid and
// true in boolean column c, masked by tailMask.
func boolTrueWord(c *vec.Column, wi int, tailMask uint64) uint64 {
	if c.Layout == vec.Const {
		if !c.Bools.Get(0) {
			return 0
		}
		if c.Valid == nil {
			return tailMask
		}

		return c.Valid[wi] & tailMask
	}
	w := c.Bools[wi] & tailMask
	if c.Valid != nil {
		w &= c.Valid[wi]
	}

	return w
}

// evalLazyConditional evaluates OpIf and OpCase lazily, running conditions and
// value branches only on undecided rows and preserving vec.Const / vec.Dict
// string layouts through branchMerger.
func (w *worker) evalLazyConditional(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	if e.op == OpIf {
		return w.evalLazyIf(e, n, idx)
	}

	return w.evalLazyCase(e, n, idx)
}

func (w *worker) evalLazyIf(e *sexpr, n int, idx []uint32) (operand, error) {
	condOp, err := w.operand(e.args[0], n, idx)
	if err != nil {
		return operand{}, err
	}
	c := condOp.cols[vec.KindBool]
	if c == nil {
		return operand{dense: true, computed: true}, nil
	}
	if c.Layout == vec.Const && c.Valid == nil {
		branch := e.args[2]
		if c.Bools.Get(0) {
			branch = e.args[1]
		}
		res, err := w.operand(branch, n, idx)
		if err != nil {
			return operand{}, err
		}

		return finishSingleBranch(res), nil
	}
	s := &w.outs[e.slot]
	truePos := s.matchPos[:0]
	falsePos := s.remPos[:0]
	if condOp.dense || idx == nil {
		words := vec.BitmapWords(n)
		tail := ^uint64(0)
		if rem := uint(n) & 63; rem != 0 {
			tail = (uint64(1) << rem) - 1
		}
		for wi := 0; wi < words; wi++ {
			mask := ^uint64(0)
			if wi == words-1 {
				mask = tail
			}
			var tWord, fWord uint64
			if c.Layout == vec.Const {
				vld := c.Valid[wi] & mask
				if c.Bools.Get(0) {
					tWord = vld
				} else {
					fWord = vld
				}
			} else {
				vld := mask
				if c.Valid != nil {
					vld &= c.Valid[wi]
				}
				bv := c.Bools[wi]
				tWord = vld & bv
				fWord = vld & ^bv
			}
			base := uint32(wi) << 6
			for tWord != 0 {
				truePos = append(truePos, base+uint32(bits.TrailingZeros64(tWord)))
				tWord &= tWord - 1
			}
			for fWord != 0 {
				falsePos = append(falsePos, base+uint32(bits.TrailingZeros64(fWord)))
				fWord &= fWord - 1
			}
		}
	} else {
		for j := 0; j < n; j++ {
			r := int(idx[j])
			if c.Valid != nil && !c.Valid.Get(r) {
				continue
			}
			if c.Bool(r) {
				truePos = append(truePos, uint32(j))
			} else {
				falsePos = append(falsePos, uint32(j))
			}
		}
	}
	s.matchPos, s.remPos = truePos, falsePos
	if len(truePos) == 0 && len(falsePos) == 0 {
		return operand{dense: true, computed: true}, nil
	}
	if len(truePos) == n {
		res, err := w.operand(e.args[1], n, idx)
		if err != nil {
			return operand{}, err
		}

		return finishSingleBranch(res), nil
	}
	if len(falsePos) == n {
		res, err := w.operand(e.args[2], n, idx)
		if err != nil {
			return operand{}, err
		}

		return finishSingleBranch(res), nil
	}
	m := &s.merger
	m.begin(n)
	if len(truePos) > 0 {
		subIdx := buildSubIdx(&s.subIdx, truePos, idx)
		val, err := w.evalSub(e.args[1], subIdx)
		if err != nil {
			return operand{}, err
		}
		var srcIdx []uint32
		if !val.dense {
			srcIdx = subIdx
		}
		m.add(&s.row, truePos, srcIdx, val)
	}
	if len(falsePos) > 0 {
		subIdx := buildSubIdx(&s.subIdx, falsePos, idx)
		val, err := w.evalSub(e.args[2], subIdx)
		if err != nil {
			return operand{}, err
		}
		var srcIdx []uint32
		if !val.dense {
			srcIdx = subIdx
		}
		m.add(&s.row, falsePos, srcIdx, val)
	}

	return m.finish(&s.row, &s.dict)
}

func (w *worker) evalLazyCase(e *sexpr, n int, idx []uint32) (operand, error) {
	s := &w.outs[e.slot]
	m := &s.merger
	numWhens := len(e.args) / 2
	hasElse := len(e.args)%2 == 1
	allUndecided := true
	remPos := s.remPos[:0]

	evalBranch := func(valExpr *sexpr, dstPos, blockIdx []uint32) error {
		var val operand
		var err error
		if valExpr.op == OpLiteral {
			val = w.literal(valExpr, len(dstPos))
		} else {
			val, err = w.evalSub(valExpr, blockIdx)
			if err != nil {
				return err
			}
		}
		var srcIdx []uint32
		if !val.dense {
			srcIdx = blockIdx
		}
		m.add(&s.row, dstPos, srcIdx, val)

		return nil
	}

	for i := 0; i < numWhens; i++ {
		condExpr, valExpr := e.args[2*i], e.args[2*i+1]
		if condExpr.op == OpLiteral {
			if condExpr.lit.Kind != vec.KindBool || !condExpr.lit.Bool {
				continue
			}
			if allUndecided {
				res, err := w.operand(valExpr, n, idx)
				if err != nil {
					return operand{}, err
				}

				return finishSingleBranch(res), nil
			}
			var remBlockIdx []uint32
			if valExpr.op != OpLiteral {
				remBlockIdx = buildSubIdx(&s.subIdx, remPos, idx)
			}
			if err := evalBranch(valExpr, remPos, remBlockIdx); err != nil {
				return operand{}, err
			}
			remPos = remPos[:0]

			break
		}

		var condOp operand
		var remBlockIdx []uint32
		var err error
		if allUndecided {
			condOp, err = w.operand(condExpr, n, idx)
		} else {
			remBlockIdx = buildSubIdx(&s.subIdx, remPos, idx)
			condOp, err = w.evalSub(condExpr, remBlockIdx)
		}
		if err != nil {
			return operand{}, err
		}
		c := condOp.cols[vec.KindBool]
		if c == nil {
			continue
		}
		if c.Layout == vec.Const {
			if !c.Bools.Get(0) {
				continue
			}
			if c.Valid == nil {
				if allUndecided {
					res, err := w.operand(valExpr, n, idx)
					if err != nil {
						return operand{}, err
					}

					return finishSingleBranch(res), nil
				}
				if err := evalBranch(valExpr, remPos, remBlockIdx); err != nil {
					return operand{}, err
				}
				remPos = remPos[:0]

				break
			}
		}

		var matchPos, nextRem []uint32
		if allUndecided {
			if condOp.dense || idx == nil {
				words := vec.BitmapWords(n)
				tail := ^uint64(0)
				if rem := uint(n) & 63; rem != 0 {
					tail = (uint64(1) << rem) - 1
				}
				matchCount := 0
				for wi := 0; wi < words; wi++ {
					mask := ^uint64(0)
					if wi == words-1 {
						mask = tail
					}
					matchCount += bits.OnesCount64(boolTrueWord(c, wi, mask))
				}
				if matchCount == 0 {
					continue
				}
				if matchCount == n {
					res, err := w.operand(valExpr, n, idx)
					if err != nil {
						return operand{}, err
					}

					return finishSingleBranch(res), nil
				}
				matchPos = sized(s.matchPos, matchCount)
				nextRem = sized(s.nextRem, n-matchCount)
				mi, ri := 0, 0
				for wi := 0; wi < words; wi++ {
					mask := ^uint64(0)
					if wi == words-1 {
						mask = tail
					}
					tw := boolTrueWord(c, wi, mask)
					fw := mask & ^tw
					base := uint32(wi) << 6
					for tw != 0 {
						matchPos[mi] = base + uint32(bits.TrailingZeros64(tw))
						mi++
						tw &= tw - 1
					}
					for fw != 0 {
						nextRem[ri] = base + uint32(bits.TrailingZeros64(fw))
						ri++
						fw &= fw - 1
					}
				}
			} else {
				matchPos = sized(s.matchPos, n)
				nextRem = sized(s.nextRem, n)
				mi, ri := 0, 0
				if c.Valid == nil && c.Layout != vec.Const {
					bools := c.Bools
					for j, r := range idx[:n] {
						if bools[r>>6]&(1<<(r&63)) != 0 {
							matchPos[mi] = uint32(j)
							mi++
						} else {
							nextRem[ri] = uint32(j)
							ri++
						}
					}
				} else {
					for j, r := range idx[:n] {
						if c.IsValid(int(r)) && c.Bool(int(r)) {
							matchPos[mi] = uint32(j)
							mi++
						} else {
							nextRem[ri] = uint32(j)
							ri++
						}
					}
				}
				matchPos, nextRem = matchPos[:mi], nextRem[:ri]
				s.matchPos, s.nextRem = matchPos, nextRem
				if mi == 0 {
					continue
				}
				if ri == 0 {
					res, err := w.operand(valExpr, n, idx)
					if err != nil {
						return operand{}, err
					}

					return finishSingleBranch(res), nil
				}
			}
			m.begin(n)
			allUndecided = false
		} else {
			if condOp.dense {
				rem := len(remPos)
				words := vec.BitmapWords(rem)
				tail := ^uint64(0)
				if r := uint(rem) & 63; r != 0 {
					tail = (uint64(1) << r) - 1
				}
				matchCount := 0
				for wi := 0; wi < words; wi++ {
					mask := ^uint64(0)
					if wi == words-1 {
						mask = tail
					}
					matchCount += bits.OnesCount64(boolTrueWord(c, wi, mask))
				}
				if matchCount == 0 {
					continue
				}
				if matchCount == rem {
					if err := evalBranch(valExpr, remPos, remBlockIdx); err != nil {
						return operand{}, err
					}
					remPos = remPos[:0]

					break
				}
				matchPos = sized(s.matchPos, matchCount)
				nextRem = sized(s.nextRem, rem-matchCount)
				mi, ri := 0, 0
				for wi := 0; wi < words; wi++ {
					mask := ^uint64(0)
					if wi == words-1 {
						mask = tail
					}
					tw := boolTrueWord(c, wi, mask)
					fw := mask & ^tw
					base := wi << 6
					for tw != 0 {
						matchPos[mi] = remPos[base+bits.TrailingZeros64(tw)]
						mi++
						tw &= tw - 1
					}
					for fw != 0 {
						nextRem[ri] = remPos[base+bits.TrailingZeros64(fw)]
						ri++
						fw &= fw - 1
					}
				}
			} else {
				rem := len(remPos)
				matchPos = sized(s.matchPos, rem)
				nextRem = sized(s.nextRem, rem)
				mi, ri := 0, 0
				if c.Valid == nil && c.Layout != vec.Const {
					bools := c.Bools
					for k, pos := range remPos {
						r := remBlockIdx[k]
						if bools[r>>6]&(1<<(r&63)) != 0 {
							matchPos[mi] = pos
							mi++
						} else {
							nextRem[ri] = pos
							ri++
						}
					}
				} else {
					for k, pos := range remPos {
						r := int(remBlockIdx[k])
						if c.IsValid(r) && c.Bool(r) {
							matchPos[mi] = pos
							mi++
						} else {
							nextRem[ri] = pos
							ri++
						}
					}
				}
				matchPos, nextRem = matchPos[:mi], nextRem[:ri]
				s.matchPos, s.nextRem = matchPos, nextRem
				if mi == 0 {
					continue
				}
				if ri == 0 {
					if err := evalBranch(valExpr, remPos, remBlockIdx); err != nil {
						return operand{}, err
					}
					remPos = remPos[:0]

					break
				}
			}
		}

		s.matchPos, s.nextRem = matchPos, nextRem
		var matchBlockIdx []uint32
		if valExpr.op != OpLiteral {
			matchBlockIdx = buildSubIdx(&s.subIdx, matchPos, idx)
		}
		if err := evalBranch(valExpr, matchPos, matchBlockIdx); err != nil {
			return operand{}, err
		}
		remPos, s.nextRem = nextRem, remPos[:0]
		s.remPos = remPos
		if len(remPos) == 0 {
			break
		}
	}

	if allUndecided {
		if hasElse {
			res, err := w.operand(e.args[len(e.args)-1], n, idx)
			if err != nil {
				return operand{}, err
			}

			return finishSingleBranch(res), nil
		}

		return operand{dense: true, computed: true}, nil
	}
	if len(remPos) > 0 && hasElse {
		elseExpr := e.args[len(e.args)-1]
		var remBlockIdx []uint32
		if elseExpr.op != OpLiteral {
			remBlockIdx = buildSubIdx(&s.subIdx, remPos, idx)
		}
		if err := evalBranch(elseExpr, remPos, remBlockIdx); err != nil {
			return operand{}, err
		}
	}

	return m.finish(&s.row, &s.dict)
}

// hasNonNull reports whether row r of o holds any non-null value.
func hasNonNull(o *operand, r int) bool {
	for k := vec.KindBool; k <= vec.KindVariant; k++ {
		if c := o.cols[k]; c != nil && c.IsValid(r) {
			return true
		}
	}

	return false
}

// allRowsNonNull reports whether o holds a non-null value in every row.
func allRowsNonNull(o *operand) bool {
	for k := vec.KindBool; k <= vec.KindVariant; k++ {
		if c := o.cols[k]; c != nil && c.Valid == nil {
			return true
		}
	}

	return false
}

// evalLazyCoalesce evaluates OpCoalesce lazily, running each argument only on
// rows where every earlier argument was null or missing, and preserves
// vec.Const / vec.Dict string layouts through branchMerger.
func (w *worker) evalLazyCoalesce(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	s := &w.outs[e.slot]
	m := &s.merger
	allUndecided := true
	remPos := s.remPos[:0]

	for _, argExpr := range e.args {
		if argExpr.op == OpLiteral && argExpr.lit.IsNull() {
			continue
		}
		var argOp operand
		var remBlockIdx []uint32
		var err error
		if allUndecided {
			argOp, err = w.operand(argExpr, n, idx)
		} else if argExpr.op == OpLiteral {
			argOp = w.literal(argExpr, len(remPos))
		} else {
			remBlockIdx = buildSubIdx(&s.subIdx, remPos, idx)
			argOp, err = w.evalSub(argExpr, remBlockIdx)
		}
		if err != nil {
			return operand{}, err
		}
		if argOp.emptyNonNull() {
			continue
		}
		if allRowsNonNull(&argOp) {
			if allUndecided {
				return finishSingleBranch(argOp), nil
			}
			var srcIdx []uint32
			if !argOp.dense {
				srcIdx = remBlockIdx
			}
			m.add(&s.row, remPos, srcIdx, argOp)

			break
		}

		matchPos := s.matchPos[:0]
		nextRem := s.nextRem[:0]
		matchSrc := s.matchIdx[:0]
		only := argOp.onlyNonNull()

		if allUndecided {
			if only != nil && (argOp.dense || idx == nil) {
				words := vec.BitmapWords(n)
				tail := ^uint64(0)
				if rem := uint(n) & 63; rem != 0 {
					tail = (uint64(1) << rem) - 1
				}
				vld := only.Valid
				matchCount := 0
				for wi := 0; wi < words; wi++ {
					mask := ^uint64(0)
					if wi == words-1 {
						mask = tail
					}
					matchCount += bits.OnesCount64(vld[wi] & mask)
				}
				if matchCount == 0 {
					continue
				}
				if matchCount == n {
					return finishSingleBranch(argOp), nil
				}
				matchPos = sized(s.matchPos, matchCount)[:0]
				nextRem = sized(s.nextRem, n-matchCount)[:0]
				for wi := 0; wi < words; wi++ {
					mask := ^uint64(0)
					if wi == words-1 {
						mask = tail
					}
					vw := vld[wi] & mask
					nw := mask & ^vw
					base := uint32(wi) << 6
					for vw != 0 {
						matchPos = append(matchPos, base+uint32(bits.TrailingZeros64(vw)))
						vw &= vw - 1
					}
					for nw != 0 {
						nextRem = append(nextRem, base+uint32(bits.TrailingZeros64(nw)))
						nw &= nw - 1
					}
				}
				matchSrc = matchPos
			} else {
				for j := 0; j < n; j++ {
					r := j
					if !argOp.dense && idx != nil {
						r = int(idx[j])
					}
					hit := false
					if only != nil {
						hit = only.Valid.Get(r)
					} else {
						hit = hasNonNull(&argOp, r)
					}
					if hit {
						matchPos = append(matchPos, uint32(j))
						matchSrc = append(matchSrc, uint32(r))
					} else {
						nextRem = append(nextRem, uint32(j))
					}
				}
				if len(matchPos) == 0 {
					continue
				}
				if len(nextRem) == 0 {
					return finishSingleBranch(argOp), nil
				}
			}
			m.begin(n)
			allUndecided = false
		} else {
			if only != nil && argOp.dense {
				rem := len(remPos)
				words := vec.BitmapWords(rem)
				tail := ^uint64(0)
				if r := uint(rem) & 63; r != 0 {
					tail = (uint64(1) << r) - 1
				}
				vld := only.Valid
				matchCount := 0
				for wi := 0; wi < words; wi++ {
					mask := ^uint64(0)
					if wi == words-1 {
						mask = tail
					}
					matchCount += bits.OnesCount64(vld[wi] & mask)
				}
				if matchCount == 0 {
					continue
				}
				if matchCount == rem {
					m.add(&s.row, remPos, nil, argOp)

					break
				}
				matchPos = sized(s.matchPos, matchCount)[:0]
				nextRem = sized(s.nextRem, rem-matchCount)[:0]
				matchSrc = sized(s.matchIdx, matchCount)[:0]
				for wi := 0; wi < words; wi++ {
					mask := ^uint64(0)
					if wi == words-1 {
						mask = tail
					}
					vw := vld[wi] & mask
					nw := mask & ^vw
					base := wi << 6
					for vw != 0 {
						k := base + bits.TrailingZeros64(vw)
						matchPos = append(matchPos, remPos[k])
						matchSrc = append(matchSrc, uint32(k))
						vw &= vw - 1
					}
					for nw != 0 {
						nextRem = append(nextRem, remPos[base+bits.TrailingZeros64(nw)])
						nw &= nw - 1
					}
				}
			} else {
				for k, pos := range remPos {
					r := k
					if !argOp.dense {
						r = int(remBlockIdx[k])
					}
					hit := false
					if only != nil {
						hit = only.Valid.Get(r)
					} else {
						hit = hasNonNull(&argOp, r)
					}
					if hit {
						matchPos = append(matchPos, pos)
						matchSrc = append(matchSrc, uint32(r))
					} else {
						nextRem = append(nextRem, pos)
					}
				}
				if len(matchPos) == 0 {
					continue
				}
				if len(nextRem) == 0 {
					var srcIdx []uint32
					if !argOp.dense {
						srcIdx = remBlockIdx
					}
					m.add(&s.row, remPos, srcIdx, argOp)

					break
				}
			}
		}

		s.matchPos, s.nextRem = matchPos, nextRem
		if len(matchSrc) > 0 && &matchSrc[0] != &matchPos[0] {
			s.matchIdx = matchSrc
		}
		m.add(&s.row, matchPos, matchSrc, argOp)
		remPos, s.nextRem = nextRem, remPos[:0]
		s.remPos = remPos
		if len(remPos) == 0 {
			break
		}
	}

	if allUndecided {
		return operand{dense: true, computed: true}, nil
	}

	return m.finish(&s.row, &s.dict)
}
