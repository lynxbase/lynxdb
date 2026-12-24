package exec

import (
	"encoding/binary"
	"maps"
	"math"
	"slices"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// NumberKey identifies a finite number as an integer when it is one, else as
// the IEEE-754 bits of the float.
type NumberKey struct {
	N     int64
	Float bool
}

// KeyOf returns the canonical numeric key of v, or false when v is not a
// finite number.
func KeyOf(v Value) (NumberKey, bool) {
	switch v.Kind {
	case vec.KindInt:
		return NumberKey{N: v.Int}, true
	case vec.KindFloat:
		if v.Float != v.Float {
			return NumberKey{}, false
		}
		if v.Float == math.Trunc(v.Float) && math.Abs(v.Float) < 1<<63 {
			return NumberKey{N: int64(v.Float)}, true
		}

		return NumberKey{N: int64(math.Float64bits(v.Float)), Float: true}, true
	}

	return NumberKey{}, false
}

// NumberSet holds the distinct finite numbers that a string IN list or
// ValueSet can match against integer and float columns.
type NumberSet struct {
	ints   map[int64]struct{}
	floats map[uint64]struct{}
	// Bounds over ints (when len(ints) > 0) and over all numbers as float64
	// (when Len() > 0) for O(1) block pruning in decide.
	minInt, maxInt     int64
	minFloat, maxFloat float64
}

// NewNumberSet returns an empty NumberSet.
func NewNumberSet() *NumberSet { return &NumberSet{} }

// NumberTextString parses s as a number without copying s.
func NumberTextString(s string) (Value, bool) {
	if len(s) == 0 {
		return Value{}, false
	}

	return numberText(unsafe.Slice(unsafe.StringData(s), len(s)))
}

// Add inserts v when it is a finite number and reports whether it was added.
func (s *NumberSet) Add(v Value) bool {
	k, ok := KeyOf(v)
	if !ok {
		return false
	}
	s.AddKey(k)

	return true
}

// AddText parses b as a number and inserts it when it parses, reporting
// whether b held a finite number.
func (s *NumberSet) AddText(b []byte) bool {
	n, ok := numberText(b)
	if !ok {
		return false
	}

	return s.Add(n)
}

// AddString parses text as a number without copying it and inserts it when it
// parses, reporting whether text held a finite number.
func (s *NumberSet) AddString(text string) bool {
	if len(text) == 0 {
		return false
	}

	return s.AddText(unsafe.Slice(unsafe.StringData(text), len(text)))
}

// AddKey inserts a canonical numeric key into s.
func (s *NumberSet) AddKey(k NumberKey) {
	first := s.Empty()
	var f float64
	if !k.Float {
		if s.ints == nil {
			s.ints = map[int64]struct{}{}
			s.minInt, s.maxInt = k.N, k.N
		} else {
			s.minInt = min(s.minInt, k.N)
			s.maxInt = max(s.maxInt, k.N)
		}
		s.ints[k.N] = struct{}{}
		f = float64(k.N)
	} else {
		bits := uint64(k.N)
		if s.floats == nil {
			s.floats = map[uint64]struct{}{}
		}
		s.floats[bits] = struct{}{}
		f = math.Float64frombits(bits)
	}
	if first {
		s.minFloat, s.maxFloat = f, f
	} else {
		s.minFloat = min(s.minFloat, f)
		s.maxFloat = max(s.maxFloat, f)
	}
}

// Empty reports whether s holds no numbers.
func (s *NumberSet) Empty() bool { return s == nil || (len(s.ints) == 0 && len(s.floats) == 0) }

// Len returns the number of distinct numeric keys held in s.
func (s *NumberSet) Len() int {
	if s == nil {
		return 0
	}

	return len(s.ints) + len(s.floats)
}

// Retained returns an estimate of heap bytes held by s.
func (s *NumberSet) Retained() int {
	if s == nil {
		return 0
	}

	return 24 * (len(s.ints) + len(s.floats))
}

// HasInts reports whether any integer column value can match s.
func (s *NumberSet) HasInts() bool { return s != nil && len(s.ints) > 0 }

// HasFloats reports whether any float column value can match s. Whole integers
// in s also match equal float values such as 123.0.
func (s *NumberSet) HasFloats() bool { return !s.Empty() }

// HasInt reports whether integer n is in s.
func (s *NumberSet) HasInt(n int64) bool {
	if s == nil || len(s.ints) == 0 {
		return false
	}
	_, ok := s.ints[n]

	return ok
}

// HasFloat reports whether float f is in s.
func (s *NumberSet) HasFloat(f float64) bool {
	if s == nil || f != f {
		return false
	}
	if f == math.Trunc(f) && math.Abs(f) < 1<<63 {
		_, ok := s.ints[int64(f)]

		return ok
	}
	_, ok := s.floats[math.Float64bits(f)]

	return ok
}

// HasValue reports whether numeric value v is in s.
func (s *NumberSet) HasValue(v Value) bool {
	switch v.Kind {
	case vec.KindInt:
		return s.HasInt(v.Int)
	case vec.KindFloat:
		return s.HasFloat(v.Float)
	}

	return false
}

func (s *NumberSet) decideInts(lo, hi int64) verdict {
	if !s.HasInts() || s.maxInt < lo || s.minInt > hi {
		return none
	}
	if lo == hi {
		if s.HasInt(lo) {
			return all
		}

		return none
	}

	return some
}

func (s *NumberSet) decideFloats(lo, hi float64, noNaN bool) verdict {
	if !s.HasFloats() {
		return none
	}
	if math.IsNaN(lo) || math.IsNaN(hi) {
		return some
	}
	if lo > hi || s.maxFloat < lo || s.minFloat > hi {
		return none
	}
	if lo == hi {
		if !s.HasFloat(lo) {
			return none
		}
		if noNaN {
			return all
		}
	}

	return some
}

func (s *NumberSet) appendKey(dst []byte) ([]byte, bool) {
	if s == nil {
		dst = binary.AppendUvarint(dst, 0)
		dst = binary.AppendUvarint(dst, 0)

		return dst, true
	}
	if s.Len()*8 > maxCondition {
		return dst, false
	}
	dst = binary.AppendUvarint(dst, uint64(len(s.ints)))
	for _, n := range slices.Sorted(maps.Keys(s.ints)) {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(n))
	}
	dst = binary.AppendUvarint(dst, uint64(len(s.floats)))
	for _, b := range slices.Sorted(maps.Keys(s.floats)) {
		dst = binary.LittleEndian.AppendUint64(dst, b)
	}

	return dst, true
}

// StringInFilter returns a two-valued scan filter testing whether col matches
// strIn as a string or nums as a number on integer/float columns of the same
// path. When nums is empty it returns strIn directly (or Bool(false) if col
// cannot hold strings).
func StringInFilter(col, strIn *Expr, nums *NumberSet) *Expr {
	allowStr := col.Kind == KindAny || col.Kind == vec.KindString
	if nums == nil || nums.Empty() {
		if !allowStr || strIn == nil {
			return Bool(false)
		}

		return strIn
	}
	var branches []*Expr
	if allowStr && strIn != nil {
		branches = append(branches, strIn)
	}
	if nums.HasInts() && (col.Kind == KindAny || col.Kind == vec.KindInt) {
		branches = append(branches, InNum(Col(col.Path, vec.KindInt), nums))
	}
	if nums.HasFloats() && (col.Kind == KindAny || col.Kind == vec.KindFloat) {
		branches = append(branches, InNum(Col(col.Path, vec.KindFloat), nums))
	}
	switch len(branches) {
	case 0:
		return Bool(false)
	case 1:
		return branches[0]
	default:
		return Or(branches...)
	}
}

// StringNotInFilter returns a two-valued scan filter testing whether col fails
// to match a string-only set without nulls or other kinds: strNotIn on string
// columns, plus NotInNum on integer/float columns when every string in the set
// parsed as a number (!hasNonNumeric). When any string in the set did not
// parse as a number, numeric values compare with it as unknown and never pass
// NOT IN in a two-valued filter.
func StringNotInFilter(col, strNotIn *Expr, nums *NumberSet, hasNonNumeric bool) *Expr {
	allowStr := col.Kind == KindAny || col.Kind == vec.KindString
	if hasNonNumeric {
		if !allowStr || strNotIn == nil {
			return Bool(false)
		}

		return strNotIn
	}
	var branches []*Expr
	if allowStr && strNotIn != nil {
		branches = append(branches, strNotIn)
	}
	if col.Kind == KindAny || col.Kind == vec.KindInt {
		branches = append(branches, NotInNum(Col(col.Path, vec.KindInt), nums))
	}
	if col.Kind == KindAny || col.Kind == vec.KindFloat {
		branches = append(branches, NotInNum(Col(col.Path, vec.KindFloat), nums))
	}
	switch len(branches) {
	case 0:
		return Bool(false)
	case 1:
		return branches[0]
	default:
		return Or(branches...)
	}
}

// IntBounds returns the minimum and maximum exact integer values in s.
func (s *NumberSet) IntBounds() (lo, hi int64, ok bool) {
	if s == nil || len(s.ints) == 0 {
		return 0, 0, false
	}

	return s.minInt, s.maxInt, true
}

// FloatBounds returns the minimum and maximum float64 values across all numbers in s.
func (s *NumberSet) FloatBounds() (lo, hi float64, ok bool) {
	if s == nil || s.Len() == 0 {
		return 0, 0, false
	}

	return s.minFloat, s.maxFloat, true
}

// Values returns all numbers in s when s.Len() <= maxN; otherwise returns (nil, false).
func (s *NumberSet) Values(maxN int) ([]Value, bool) {
	if s == nil || s.Len() == 0 || s.Len() > maxN {
		return nil, false
	}
	out := make([]Value, 0, s.Len())
	for n := range s.ints {
		out = append(out, Value{Kind: vec.KindInt, Int: n})
	}
	for bits := range s.floats {
		out = append(out, Value{Kind: vec.KindFloat, Float: math.Float64frombits(bits)})
	}

	return out, true
}
