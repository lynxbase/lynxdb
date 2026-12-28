// Package exec runs logical query plans over a snapshot of a columnar table,
// one block at a time on every core.
//
// A path of the table may hold values of several kinds. A column reference
// names the kind it reads, and then sees only the values of that kind, or
// KindAny, and then sees every value. A row whose path holds no value of the
// referenced kind is missing for that reference; a JSON null is missing too.
//
// Filters are two-valued: a comparison or a text match with a missing value
// is false, and Not inverts that. A string compared with a number is read as
// the number it holds, and the comparison is false for a string that holds
// none; a boolean literal compares with booleans.
//
// Scalar functions compute a value per row. A function of a value it cannot
// take, of a null or of a missing one gives a null, which IsNull, IsMissing,
// Coalesce, If and Case tell apart from a value as their comments say; the
// functions of the IR come as Funcs. Arithmetic reads a string as the number
// it holds, keeps integers, gives a float when either side is one, and gives
// no value when dividing by zero or for a string that holds no number; Add
// joins two strings.
// Inside a scalar function, comparisons, And, Or and Not are three-valued:
// they give no value where the outcome depends on a value that is not there.
//
// Group keys keep the kind of every value, so 1 and "1" form two groups,
// while a number is one key whether it is stored as an integer or a float.
// The rows where a key is null or missing form one more group, whose key is
// null.
//
// Aggregates: Count without an argument counts rows; with one it counts the
// rows where the argument has a value. CountDistinct counts the distinct
// values of the argument, telling kinds apart as group keys do and
// identifying a value by its 128-bit hash. Sum, Min, Max, Avg, Var, Stdev
// and Percentile read integers, floats and the numbers that strings hold,
// and skip values of every other kind; the result of the first three is an
// integer when every number read was one, a float otherwise, and the others
// are always floats. Min and Max read the other strings too, which order
// after every number as in a sort: the Min of a group is a string only when
// the group holds no number, and its Max is a string when it holds one. An
// aggregate that read no value is null.
//
// A group's state is a row of 64-bit words, and for the aggregates that need
// more, states of variable size that the words refer to: the extreme string
// of a Min or a Max, as long as that string, the set of hashes or the sketch
// of an ApproxDistinct, of at most 4 KB, and the two stores of a Percentile,
// which grow with the range of the values to at most 16 KB each.
package exec

import (
	"regexp"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/regex"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// KindAny is the kind of a column reference that reads values of every kind.
const KindAny vec.Kind = 0

// Op identifies what an expression node computes.
type Op uint8

// The operations of an expression tree.
const (
	OpColumn Op = iota + 1
	OpLiteral
	OpEq
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
	OpAnd
	OpOr
	OpNot
	OpMatch
	OpHourOfDay
	OpMinuteOfHour
	OpSecondOfMinute
	OpDayOfMonth
	OpMonthOfYear
	OpYear
	OpAdd
	OpSub
	OpNeg
	OpMul
	OpDiv
	OpMod
	OpBin
	OpIf
	OpCase
	OpCoalesce
	OpIsNull
	OpIsMissing
	OpMatchAny
	OpIndexOf
	OpTotal
	OpFunc
	// OpIn is true where its argument is a string of Set, and gives no
	// value where it holds no string.
	OpIn
	// OpInNum is true where its argument is an integer or float of Nums
	// (or not in Nums when Not is set), and gives no value where it holds
	// no finite number.
	OpInNum
	// OpInSet is true where its argument is a string of ValueSet (or not
	// in ValueSet when Not is set), and gives no value where it holds no
	// string.
	OpInSet
	// OpAtLeast is true where at least Value.Int of its arguments are. It
	// is a filter, two-valued as And and Or are there.
	OpAtLeast
	// OpExtract extracts capture group Group of Regex from its argument,
	// giving null on no match or "" when EmptyOnMiss is set.
	OpExtract
	// OpLength returns the number of Unicode code points in the text form of
	// its argument, and gives no value where the argument is null or missing.
	OpLength
	// OpByteLength returns the number of UTF-8 bytes in the text form of its
	// argument, and gives no value where the argument is null or missing.
	OpByteLength
	// OpRegexpReplace replaces matches of Replace in the canonical text form of
	// its argument, and gives no value where the argument is null or missing.
	OpRegexpReplace
	// OpJSONExtract extracts one or more constant JSON or spath paths from a
	// JSON string or binary variant operand.
	OpJSONExtract
	// OpConcat concatenates the canonical text forms of its arguments, giving
	// no value where any argument is null or missing.
	OpConcat
	// OpLower returns the lower-case text form of its argument, giving no
	// value where the argument is null or missing.
	OpLower
	// OpUpper returns the upper-case text form of its argument, giving no
	// value where the argument is null or missing.
	OpUpper
	// OpSubstr returns the 1-based rune substring of the text form of its
	// first argument, giving no value where any argument is null or missing.
	OpSubstr
	// OpLookup probes Lookup by its key arguments and returns column LookupCol
	// (or true on match when LookupCol == LookupMatchCol), giving no value on
	// null keys or unmatched rows.
	OpLookup
	// OpStreamCol reads column StreamCol produced by a StreamStats stage for
	// the open block.
	OpStreamCol

	// opPlace is where a row is in the table, for reading its fields once
	// the rows of the result are known.
	opPlace
	// opShredJSON reads a constant key path of a shredded object column
	// directly from its stored subcolumn, falling back to any prefix column
	// or _rest variant overflow present in the block.
	opShredJSON
	opBM25
)

// RegexSpec holds a compiled regular expression shared by OpExtract nodes.
type RegexSpec struct {
	Pattern string
	Re      *regexp.Regexp
	Prog    *regex.Program
	onCall  func()
}

// NewRegexSpec compiles pattern into a RegexSpec backed by the zero-alloc
// colstore regex engine.
func NewRegexSpec(pattern string) (*RegexSpec, error) {
	prog, err := regex.Compile(pattern)
	if err != nil {
		return nil, err
	}

	return &RegexSpec{
		Pattern: pattern,
		Re:      prog.Regexp(),
		Prog:    prog,
	}, nil
}

// ReplaceSpec holds a compiled regular-expression replacer shared by
// OpRegexpReplace nodes.
type ReplaceSpec struct {
	Pattern     string
	Replacement string
	Template    string
	FirstOnly   bool
	Replacer    *regex.Replacer
	onCall      func()
}

// NewReplaceSpec compiles pattern and LynxDB replacement syntax into a
// ReplaceSpec backed by the zero-alloc colstore regex engine.
func NewReplaceSpec(pattern, replacement string, firstOnly bool) (*ReplaceSpec, error) {
	rc, err := regex.CompileReplacer(pattern, replacement, firstOnly)
	if err != nil {
		return nil, err
	}

	return &ReplaceSpec{
		Pattern:     pattern,
		Replacement: replacement,
		Template:    rc.Template(),
		FirstOnly:   firstOnly,
		Replacer:    rc,
	}, nil
}

// Expr is a node of an expression tree; which fields it uses depends on Op.
type Expr struct {
	score *scorePlan
	// Path and Kind name the column of an OpColumn node. On an OpFunc
	// node, Kind narrows the result kind when non-zero (KindAny leaves it
	// unconstrained).
	Path string
	// Value is the constant of an OpLiteral node.
	Value Value
	// Pattern is what an OpMatch node searches for in its argument.
	Pattern tokenfilter.Pattern
	// NewFunc gives an OpFunc node its function. The executor calls it once
	// for every goroutine that computes the node, so a function may keep
	// memory of its own.
	NewFunc func() Func
	// Name identifies the function of an OpFunc node: the executor computes
	// once the nodes of one name whose arguments are the same. A node
	// without a name is computed on its own.
	Name string
	// Set holds the strings of an OpIn node; nothing writes to it once the
	// node is made.
	Set map[string]struct{}
	// Nums holds the numbers of an OpInNum node; nothing writes to it once
	// the node is made.
	Nums *NumberSet
	// ValueSet holds the immutable set of an OpInSet node.
	ValueSet *ValueSet
	// Regex, Group, EmptyOnMiss, and IRText configure an OpExtract node.
	Regex *RegexSpec
	Group int
	// Replace configures an OpRegexpReplace node.
	Replace *ReplaceSpec
	// JSON configures an OpJSONExtract node.
	JSON *JSONSpec
	// Lookup, LookupCol, and LookupField configure an OpLookup node.
	Lookup    *LookupTable
	LookupCol int
	// StreamCol and StreamKinds configure an OpStreamCol node.
	StreamCol   int
	StreamKinds uint8
	Args        []*Expr
	// Packed small fields to minimize per-Expr allocation size.
	Op   Op
	Kind vec.Kind
	// Strict is set for an OpFunc node that gives no value when any argument
	// has none, allowing the executor to skip absent and sparse rows.
	Strict bool
	// Not negates membership in OpInNum and OpInSet (for non-null values).
	Not         bool
	EmptyOnMiss bool
	IRText      bool
	LookupField bool
}

// Func computes a value from the values of its arguments in one row; an
// argument without a value is a null, or the zero Value where the row does
// not hold the field. It gives the same value for the same arguments, so it
// may be computed once for each of their combinations. A value that holds
// bytes may be built in buf, which is returned for the next call; the value
// is used before that call.
type Func func(args []Value, buf []byte) (Value, []byte)

// In tests whether x is one of the strings of set, which it keeps.
func In(x *Expr, set map[string]struct{}) *Expr {
	return &Expr{Op: OpIn, Set: set, Args: []*Expr{x}}
}

// InNum tests whether x is one of the numbers of set, which it keeps.
func InNum(x *Expr, set *NumberSet) *Expr {
	return &Expr{Op: OpInNum, Nums: set, Args: []*Expr{x}}
}

// NotInNum tests whether x is a finite number not in set, which it keeps.
func NotInNum(x *Expr, set *NumberSet) *Expr {
	return &Expr{Op: OpInNum, Nums: set, Not: true, Args: []*Expr{x}}
}

// InSet tests whether x is one of the strings of set, which it keeps.
func InSet(x *Expr, set *ValueSet) *Expr {
	return &Expr{Op: OpInSet, ValueSet: set, Args: []*Expr{x}}
}

// NotInSet tests whether x is a string not in set, which it keeps.
func NotInSet(x *Expr, set *ValueSet) *Expr {
	return &Expr{Op: OpInSet, ValueSet: set, Not: true, Args: []*Expr{x}}
}

// inNumCall returns the OpInNum e as the function it is where it gives a value
// rather than filters: true where its argument matches its numeric set, and no
// value where it holds no finite number.
func inNumCall(e *Expr) *Expr {
	nums, neg := e.Nums, e.Not

	c := Call(func() Func {
		return func(args []Value, buf []byte) (Value, []byte) {
			v := args[0]
			switch v.Kind {
			case vec.KindInt:
				return boolValue(nums.HasInt(v.Int) != neg), buf
			case vec.KindFloat:
				if v.Float != v.Float {
					return Value{Kind: vec.KindNull}, buf
				}

				return boolValue(nums.HasFloat(v.Float) != neg), buf
			}

			return Value{Kind: vec.KindNull}, buf
		}
	}, e.Args...)
	c.Strict = true
	c.Kind = vec.KindBool

	return c
}

// inSetCall returns the OpInSet e as the function it is where it gives a value
// rather than filters: true where its argument matches its string set, and no
// value where it holds no string.
func inSetCall(e *Expr) *Expr {
	set, neg := e.ValueSet, e.Not

	c := Call(func() Func {
		return func(args []Value, buf []byte) (Value, []byte) {
			if args[0].Kind != vec.KindString {
				return Value{Kind: vec.KindNull}, buf
			}

			return boolValue(set.ContainsBytes(args[0].Bytes) != neg), buf
		}
	}, e.Args...)
	c.Strict = true
	c.Kind = vec.KindBool

	return c
}

// inCall returns the OpIn e as the function it is where it gives a value
// rather than filters: true where its argument is a string of its set, and
// no value where it holds no string.
func inCall(e *Expr) *Expr {
	set := e.Set

	c := Call(func() Func {
		return func(args []Value, buf []byte) (Value, []byte) {
			if args[0].Kind != vec.KindString {
				return Value{Kind: vec.KindNull}, buf
			}
			_, found := set[string(args[0].Bytes)]

			return boolValue(found), buf
		}
	}, e.Args...)
	c.Strict = true
	c.Kind = vec.KindBool

	return c
}

// Call computes a function of at least one argument row by row.
func Call(newFunc func() Func, args ...*Expr) *Expr {
	return &Expr{Op: OpFunc, NewFunc: newFunc, Args: args}
}

// Value is one scalar; the zero Value is null.
type Value struct {
	Kind  vec.Kind
	Int   int64
	Float float64
	Bool  bool
	Bytes []byte
}

// IsNull reports whether v holds no value.
func (v Value) IsNull() bool { return v.Kind == KindAny || v.Kind == vec.KindNull }

// Col refers to the values of kind at path; in a plan node above an
// aggregate or a projection, path names one of its input's columns.
func Col(path string, kind vec.Kind) *Expr { return &Expr{Op: OpColumn, Path: path, Kind: kind} }

// Time refers to the row timestamp in nanoseconds.
func Time() *Expr { return Col(part.TimePath, vec.KindInt) }

// Str is a string literal.
func Str(s string) *Expr {
	return &Expr{Op: OpLiteral, Value: Value{Kind: vec.KindString, Bytes: []byte(s)}}
}

// Int is an integer literal.
func Int(v int64) *Expr { return &Expr{Op: OpLiteral, Value: Value{Kind: vec.KindInt, Int: v}} }

// Float is a float literal.
func Float(v float64) *Expr {
	return &Expr{Op: OpLiteral, Value: Value{Kind: vec.KindFloat, Float: v}}
}

// Bool is a boolean literal.
func Bool(v bool) *Expr { return &Expr{Op: OpLiteral, Value: Value{Kind: vec.KindBool, Bool: v}} }

func pair(op Op, a, b *Expr) *Expr { return &Expr{Op: op, Args: []*Expr{a, b}} }

// Eq is a == b.
func Eq(a, b *Expr) *Expr { return pair(OpEq, a, b) }

// Ne is a != b, false when either side is missing.
func Ne(a, b *Expr) *Expr { return pair(OpNe, a, b) }

// Lt is a < b.
func Lt(a, b *Expr) *Expr { return pair(OpLt, a, b) }

// Le is a <= b.
func Le(a, b *Expr) *Expr { return pair(OpLe, a, b) }

// Gt is a > b.
func Gt(a, b *Expr) *Expr { return pair(OpGt, a, b) }

// Ge is a >= b.
func Ge(a, b *Expr) *Expr { return pair(OpGe, a, b) }

// And is true when every argument is.
func And(args ...*Expr) *Expr { return &Expr{Op: OpAnd, Args: args} }

// Or is true when any argument is.
func Or(args ...*Expr) *Expr { return &Expr{Op: OpOr, Args: args} }

// Not inverts a.
func Not(a *Expr) *Expr { return &Expr{Op: OpNot, Args: []*Expr{a}} }

// MaxAtLeast is the most arguments an AtLeast takes.
const MaxAtLeast = 255

// AtLeast is true when at least n of the arguments are, of which it takes
// MaxAtLeast at most.
func AtLeast(n int, args ...*Expr) *Expr {
	return &Expr{Op: OpAtLeast, Value: Value{Kind: vec.KindInt, Int: int64(n)}, Args: args}
}

// Match is true when the string a holds the pattern.
func Match(a *Expr, p tokenfilter.Pattern) *Expr {
	return &Expr{Op: OpMatch, Pattern: p, Args: []*Expr{a}}
}

// MatchAny is true when a string that the row holds at any path, also inside
// an array or an object, holds the pattern, or for a pattern of a word of
// digits, when a number of the row is that number or has it as its whole
// part.
func MatchAny(p tokenfilter.Pattern) *Expr { return &Expr{Op: OpMatchAny, Pattern: p} }

// HourOfDay is the UTC hour, 0 to 23, of a time in nanoseconds.
func HourOfDay(t *Expr) *Expr { return &Expr{Op: OpHourOfDay, Args: []*Expr{t}} }

// MinuteOfHour is the UTC minute, 0 to 59, of a time in nanoseconds.
func MinuteOfHour(t *Expr) *Expr { return &Expr{Op: OpMinuteOfHour, Args: []*Expr{t}} }

// SecondOfMinute is the UTC second, 0 to 59, of a time in nanoseconds.
func SecondOfMinute(t *Expr) *Expr { return &Expr{Op: OpSecondOfMinute, Args: []*Expr{t}} }

// DayOfMonth is the UTC day of month, 1 to 31, of a time in nanoseconds.
func DayOfMonth(t *Expr) *Expr { return &Expr{Op: OpDayOfMonth, Args: []*Expr{t}} }

// MonthOfYear is the UTC month, 1 to 12, of a time in nanoseconds.
func MonthOfYear(t *Expr) *Expr { return &Expr{Op: OpMonthOfYear, Args: []*Expr{t}} }

// YearOf is the UTC calendar year of a time in nanoseconds.
func YearOf(t *Expr) *Expr { return &Expr{Op: OpYear, Args: []*Expr{t}} }

// Add is a + b.
func Add(a, b *Expr) *Expr { return pair(OpAdd, a, b) }

// Sub is a - b.
func Sub(a, b *Expr) *Expr { return pair(OpSub, a, b) }

// Neg is -a, preserving IEEE-754 sign negation for floats (so -0.0 stays -0.0).
func Neg(a *Expr) *Expr { return &Expr{Op: OpNeg, Args: []*Expr{a}} }

// Mul is a * b.
func Mul(a, b *Expr) *Expr { return pair(OpMul, a, b) }

// Div is a / b, truncated for integers and missing when b is zero.
func Div(a, b *Expr) *Expr { return pair(OpDiv, a, b) }

// Mod is the remainder of the integer division a / b.
func Mod(a, b *Expr) *Expr { return pair(OpMod, a, b) }

func call(op Op, args ...*Expr) *Expr { return &Expr{Op: op, Args: args} }

// Bin is the start of the bucket of the given width that holds x: the
// largest multiple of width that is not above x.
func Bin(x, width *Expr) *Expr { return call(OpBin, x, width) }

// If is a where cond is true and b where it is false.
func If(cond, a, b *Expr) *Expr { return call(OpIf, cond, a, b) }

// Case takes conditions and values in turn, then optionally a default: it
// is the value after the first condition that is true, or else the default.
func Case(args ...*Expr) *Expr { return call(OpCase, args...) }

// Coalesce is the first argument that has a value.
func Coalesce(args ...*Expr) *Expr { return call(OpCoalesce, args...) }

// IsNull is true where a holds a null.
func IsNull(a *Expr) *Expr { return call(OpIsNull, a) }

// IsMissing is true where a holds neither a value nor a null.
func IsMissing(a *Expr) *Expr { return call(OpIsMissing, a) }

// IndexOf is how many characters precede the first occurrence of the string
// needle in s, and has no value when there is none.
func IndexOf(s, needle *Expr) *Expr { return call(OpIndexOf, s, needle) }

// Extract returns capture group group of spec from x, or null on no match
// (or "" when emptyOnMiss is set).
func Extract(x *Expr, spec *RegexSpec, group int, emptyOnMiss bool) *Expr {
	return &Expr{Op: OpExtract, Regex: spec, Group: group, EmptyOnMiss: emptyOnMiss, Args: []*Expr{x}}
}

// ExtractIR returns capture group group of spec from x using canonical IR text
// formatting for non-string inputs (matching irfunc regexp_extract).
func ExtractIR(x *Expr, spec *RegexSpec, group int) *Expr {
	return &Expr{Op: OpExtract, Regex: spec, Group: group, IRText: true, Args: []*Expr{x}}
}

// Length returns the number of Unicode code points in the text form of x.
func Length(x *Expr) *Expr { return call(OpLength, x) }

// ByteLength returns the number of UTF-8 bytes in the text form of x.
func ByteLength(x *Expr) *Expr { return call(OpByteLength, x) }

// RegexpReplace replaces matches of spec in the canonical text form of x.
func RegexpReplace(x *Expr, spec *ReplaceSpec) *Expr {
	return &Expr{Op: OpRegexpReplace, Replace: spec, Args: []*Expr{x}}
}

// JSONExtract extracts the paths compiled in spec from x.
func JSONExtract(x *Expr, spec *JSONSpec) *Expr {
	return &Expr{Op: OpJSONExtract, JSON: spec, Args: []*Expr{x}}
}

// Concat concatenates the canonical text forms of args.
func Concat(args ...*Expr) *Expr { return call(OpConcat, args...) }

// Lower returns the lower-case text form of x.
func Lower(x *Expr) *Expr { return call(OpLower, x) }

// Upper returns the upper-case text form of x.
func Upper(x *Expr) *Expr { return call(OpUpper, x) }

// Substr returns the 1-based substring of the text form of args[0] starting at
// args[1] with optional rune length args[2].
func Substr(args ...*Expr) *Expr { return call(OpSubstr, args...) }

// Lookup probes table by keys and returns column col (or LookupMatchCol).
func Lookup(table *LookupTable, col int, keys ...*Expr) *Expr {
	return &Expr{Op: OpLookup, Lookup: table, LookupCol: col, Args: keys}
}

// LookupField returns an OpLookup node whose unmatched rows are treated as
// absent fields rather than explicit nulls (matching joinIterator semantics).
func LookupField(table *LookupTable, col int, keys ...*Expr) *Expr {
	return &Expr{Op: OpLookup, Lookup: table, LookupCol: col, LookupField: true, Args: keys}
}

// StreamCol returns an OpStreamCol node reading column col produced by a
// StreamStats stage with result kind bitmask kinds.
func StreamCol(col int, kinds uint8) *Expr {
	return &Expr{Op: OpStreamCol, StreamCol: col, StreamKinds: kinds}
}

// Total is the sum of the numbers that a column of an aggregate holds over
// its groups: all of them in the filter above the aggregate, and those that
// pass that filter in the projection. The groups are then all held until it
// is known.
func Total(column *Expr) *Expr { return call(OpTotal, column) }

// EvalConst evaluates e once when it depends on no columns and contains no
// volatile functions. Null literals and null results carry vec.KindNull.
func EvalConst(e *Expr) (Value, bool) {
	if e == nil {
		return Value{}, false
	}
	switch e.Op {
	case OpLiteral:
		if e.Value.IsNull() {
			return Value{Kind: vec.KindNull}, true
		}

		return e.Value, true
	case OpColumn, OpMatchAny, opPlace, opShredJSON, OpTotal,
		OpIn, OpInNum, OpInSet, OpAtLeast,
		OpExtract, OpRegexpReplace, OpJSONExtract, OpLookup, OpStreamCol:
		return Value{}, false
	case OpFunc:
		// Volatile functions are left unnamed by irplan and must not fold.
		if e.NewFunc == nil || e.Name == "" {
			return Value{}, false
		}

		return evalConstFunc(e)
	}
	if len(e.Args) == 0 {
		return Value{}, false
	}
	var stack [4]Value
	vals := stack[:0]
	if len(e.Args) > len(stack) {
		vals = make([]Value, 0, len(e.Args))
	}
	for _, a := range e.Args {
		v, ok := EvalConst(a)
		if !ok {
			return Value{}, false
		}
		vals = append(vals, v)
	}
	v, _ := scalarValue(e.Op, &e.Pattern, vals, nil)

	return finishConstValue(v), true
}

func evalConstFunc(e *Expr) (Value, bool) {
	vals := make([]Value, 0, len(e.Args))
	for _, a := range e.Args {
		v, ok := EvalConst(a)
		if !ok {
			return Value{}, false
		}
		vals = append(vals, v)
	}
	if e.Strict {
		for _, a := range vals {
			if a.IsNull() {
				return Value{Kind: vec.KindNull}, true
			}
		}
	}
	fn := e.NewFunc()
	v, _ := fn(vals, nil)

	return finishConstValue(v), true
}

func finishConstValue(v Value) Value {
	if v.IsNull() {
		return Value{Kind: vec.KindNull}
	}
	if (v.Kind == vec.KindString || v.Kind == vec.KindVariant) && len(v.Bytes) > 0 {
		v.Bytes = slices.Clone(v.Bytes)
	}

	return v
}
