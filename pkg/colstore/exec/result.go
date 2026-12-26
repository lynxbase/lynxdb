package exec

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Stats describes what a query read and held.
type Stats struct {
	// BM25 blocks and 128-row ranges eliminated by score bounds.
	BM25SkippedBlocks, BM25SkippedMini int64
	// Blocks is the number of blocks opened; the skipped ones were ruled out
	// before that by sort key, token filter or time range.
	Blocks         int64
	SkippedByKey   int64
	SkippedByToken int64
	SkippedByTime  int64
	// SkippedAsEmpty counts the blocks left out because an earlier query
	// with the same filter found no row in them.
	SkippedAsEmpty int64
	// SkippedByStats counts opened blocks that the filter rejected from
	// column statistics and constants, without decoding a column.
	SkippedByStats int64
	// CountedByIndex counts blocks whose rows were aggregated from the part
	// index without opening them, and CountedByEntries those whose rows were
	// counted from the index and whose distinct values were read without the
	// rows they are in.
	CountedByIndex   int64
	CountedByEntries int64
	// ReusedBlocks counts blocks whose partial aggregate came from a previous
	// query run via the result cache without opening or scanning them.
	ReusedBlocks int64
	// CountedByTime counts blocks whose rows were counted by groups from
	// their rows by bucket of time, without the time of each row: those of
	// a count by buckets of time, and those that the time range of any
	// count of rows cuts.
	CountedByTime int64
	// CountedByTimePartial counts blocks counted by bucket of time that had
	// to decode _time on at least one partial boundary bucket via timesWithin.
	CountedByTimePartial int64
	// TimeMissedFilter, TimeMissedRecord, TimeMissedKeys and
	// TimeMissedNulls count the blocks that such a count could not take
	// from the buckets and counted row by row: the filter passed only some
	// of their rows, they had no record in buckets that divide the granule
	// of the time keys, a column key held several values, or a column key
	// held a value in some rows only.
	TimeMissedFilter int64
	TimeMissedRecord int64
	TimeMissedKeys   int64
	TimeMissedNulls  int64
	// ColumnsSearched counts the columns that matches over every string
	// column decoded, and ColumnsSkippedByToken those whose token filter
	// ruled the pattern out.
	ColumnsSearched       int64
	ColumnsSkippedByToken int64
	// WordsByList, WordsByFilter and WordsByText count, for each word of
	// the filter in each opened block, what settled it: the lists of the
	// block's index of words, its token filters, or a search of its text.
	// CountedByDirectory counts the blocks whose rows a count of one word
	// took from the directory of such an index, without a list.
	WordsByList        int64
	WordsByFilter      int64
	WordsByText        int64
	CountedByDirectory int64
	// TextPagesRead and TextPagesSkipped count the pages of text that the
	// search of some values of a column decoded and those it left unread.
	TextPagesRead    int64
	TextPagesSkipped int64
	// BlocksMatched and RowsMatched count what passed the filter.
	BlocksMatched int64
	RowsMatched   int64
	// AggregatedByCode counts the blocks whose rows were grouped, or whose
	// distinct values were counted, by the codes of a part dictionary
	// without their strings.
	AggregatedByCode int64
	// ColumnsFilteredByCode counts the columns of blocks that a predicate
	// on their strings selected rows of by the codes of a part dictionary,
	// testing a string once for the part, and ColumnsRuledOutByDictionary
	// those that it left unread because the layout of the dictionary tells
	// that none of its strings holds the pattern.
	ColumnsFilteredByCode       int64
	ColumnsRuledOutByDictionary int64
	// HeldBytes is the memory the query held at its end: arenas, logs and
	// reusable buffers.
	HeldBytes int64
	// SpilledBytes is the total on-disk bytes written to out-of-core spill
	// files during this query execution.
	SpilledBytes int64
	// Ordered is set when the groups were aggregated in sort key order.
	Ordered bool
	// HashedFor says what in the rows kept a plan that was laid out for
	// sort key order from running in it.
	HashedFor string
}

// Add merges another execution's stats into s.
func (s *Stats) Add(other Stats) {
	s.BM25SkippedBlocks += other.BM25SkippedBlocks
	s.BM25SkippedMini += other.BM25SkippedMini
	s.Blocks += other.Blocks
	s.SkippedByKey += other.SkippedByKey
	s.SkippedByToken += other.SkippedByToken
	s.SkippedByTime += other.SkippedByTime
	s.SkippedAsEmpty += other.SkippedAsEmpty
	s.SkippedByStats += other.SkippedByStats
	s.CountedByIndex += other.CountedByIndex
	s.CountedByEntries += other.CountedByEntries
	s.ReusedBlocks += other.ReusedBlocks
	s.CountedByTime += other.CountedByTime
	s.CountedByTimePartial += other.CountedByTimePartial
	s.TimeMissedFilter += other.TimeMissedFilter
	s.TimeMissedRecord += other.TimeMissedRecord
	s.TimeMissedKeys += other.TimeMissedKeys
	s.TimeMissedNulls += other.TimeMissedNulls
	s.ColumnsSearched += other.ColumnsSearched
	s.ColumnsSkippedByToken += other.ColumnsSkippedByToken
	s.WordsByList += other.WordsByList
	s.WordsByFilter += other.WordsByFilter
	s.WordsByText += other.WordsByText
	s.CountedByDirectory += other.CountedByDirectory
	s.TextPagesRead += other.TextPagesRead
	s.TextPagesSkipped += other.TextPagesSkipped
	s.BlocksMatched += other.BlocksMatched
	s.RowsMatched += other.RowsMatched
	s.AggregatedByCode += other.AggregatedByCode
	s.ColumnsFilteredByCode += other.ColumnsFilteredByCode
	s.ColumnsRuledOutByDictionary += other.ColumnsRuledOutByDictionary
	s.HeldBytes += other.HeldBytes
	s.SpilledBytes += other.SpilledBytes
	s.Ordered = s.Ordered && other.Ordered
	if s.HashedFor == "" {
		s.HashedFor = other.HashedFor
	}
}

// Column is one column of a result, whose rows Result.Value reads.
type Column struct {
	Name string
	// Kind is the kind of every value, or KindAny when rows differ in kind
	// or all are null; Kinds then holds the kind of each row, null rows as
	// KindAny.
	Kind  vec.Kind
	Kinds []vec.Kind
	// values holds the rows in the flat layout, a row in the buffer of its
	// own kind, but for the bytes of strings and variants, which strs holds.
	values vec.Column
	strs   strBytes
	// Field is set for a column that holds a field of the events as it is
	// stored: a row without a value there does not hold the field, where in
	// any other column it holds null.
	Field bool
}

// Valid returns the validity bitmap of c, or nil when every row holds a value.
func (c *Column) Valid() vec.Bitmap { return c.values.Valid }

// Ints returns the flat integer backing slice of c.
func (c *Column) Ints() []int64 { return c.values.Ints }

// Floats returns the flat float64 backing slice of c.
func (c *Column) Floats() []float64 { return c.values.Floats }

// Bools returns the flat boolean bitmap of c.
func (c *Column) Bools() vec.Bitmap { return c.values.Bools }

// Bytes returns the string or variant bytes of row.
func (c *Column) Bytes(row int) []byte {
	if len(c.strs.wraps) == 0 {
		return c.strs.data[c.strs.ends[row]:c.strs.ends[row+1]]
	}

	return c.strs.bytes(row)
}

// StringParts returns the flat offset and byte buffers of c when no 4 GiB wrap
// is present. Row i is data[ends[i]:ends[i+1]]. The first offset may be
// nonzero for a sliced result.
func (c *Column) StringParts() (ends []uint32, data []byte, ok bool) {
	if len(c.strs.wraps) != 0 {
		return nil, nil, false
	}

	return c.strs.ends, c.strs.data, true
}

// HasValueInRange reports whether any row in [start, end) holds a non-missing
// value (Kind != KindAny).
func (c *Column) HasValueInRange(start, end int) bool {
	if start >= end {
		return false
	}
	if c.Kinds == nil {
		if c.Kind == KindAny {
			return false
		}
		if c.values.Valid == nil {
			return true
		}
		for i := start; i < end; i++ {
			if c.values.Valid.Get(i) {
				return true
			}
		}

		return false
	}
	valid := c.values.Valid
	for i := start; i < end; i++ {
		if (valid == nil || valid.Get(i)) && c.Kinds[i] != KindAny {
			return true
		}
	}

	return false
}

// NewColumn constructs a Result Column named name from values. When field is
// true, KindAny entries represent absent event fields rather than explicit nulls.
func NewColumn(name string, field bool, values []Value) Column {
	var cv colVec
	cv.reserve(len(values), 0)
	for _, v := range values {
		cv.appendValue(v)
	}
	col := cv.column(name)
	col.Field = field

	return col
}

// Result is the rows a query produced.
type Result struct {
	// HasMore records the qualifying row beyond a requested event page.
	HasMore bool
	// MatchedAll reports that the scan counted every matching input row.
	MatchedAll bool
	Columns    []Column
	Rows       int
	Stats      Stats
	// RestResolved names fields that were resolved from _rest overflow columns
	// during execution, sorted without repeats.
	RestResolved []string
}

// RetainedBytes returns the heap capacity, in bytes, retained by the result's
// columns.
func (r *Result) RetainedBytes() int64 {
	if r == nil {
		return 0
	}
	var n int64
	for i := range r.Columns {
		c := &r.Columns[i]
		n += int64(cap(c.Kinds))
		n += 8 * int64(cap(c.values.Ints)+cap(c.values.Floats)+cap(c.values.Bools)+cap(c.values.Valid))
		n += 4*int64(cap(c.strs.ends)) + 8*int64(cap(c.strs.wraps)) + int64(cap(c.strs.data))
	}

	return n
}

// Slice returns a view of rows [from, to) of r. When from is a multiple of 64
// and string columns have no 4 GiB wraps, all backing buffers are shared with
// zero copies.
func (r *Result) Slice(from, to int) *Result {
	if r == nil {
		return nil
	}
	if from < 0 {
		from = 0
	}
	if to > r.Rows {
		to = r.Rows
	}
	if from >= to {
		return &Result{Columns: r.Columns, Rows: 0}
	}
	if from == 0 && to == r.Rows {
		return r
	}
	n := to - from
	cols := make([]Column, len(r.Columns))
	for i := range r.Columns {
		src := &r.Columns[i]
		dst := Column{
			Name:  src.Name,
			Kind:  src.Kind,
			Field: src.Field,
		}
		dst.values.Kind = src.values.Kind
		dst.values.Layout = src.values.Layout
		dst.values.Rows = n
		if src.Kinds != nil {
			dst.Kinds = src.Kinds[from:to]
		}
		if len(src.values.Ints) >= to {
			dst.values.Ints = src.values.Ints[from:to]
		}
		if len(src.values.Floats) >= to {
			dst.values.Floats = src.values.Floats[from:to]
		}
		if src.values.Valid != nil {
			dst.values.Valid = sliceBitmap(src.values.Valid, from, to)
		}
		if src.values.Bools != nil {
			dst.values.Bools = sliceBitmap(src.values.Bools, from, to)
		}
		if len(src.strs.ends) > to {
			if len(src.strs.wraps) == 0 {
				dst.strs = strBytes{
					ends: src.strs.ends[from : to+1],
					data: src.strs.data,
				}
			} else {
				dst.strs = sliceStrBytesWrapped(&src.strs, from, to)
			}
		}
		cols[i] = dst
	}

	return &Result{
		Columns: cols,
		Rows:    n,
	}
}

func sliceBitmap(src vec.Bitmap, from, to int) vec.Bitmap {
	n := to - from
	if from&63 == 0 {
		startWord := from >> 6
		endWord := startWord + vec.BitmapWords(n)
		if endWord <= len(src) {
			return src[startWord:endWord]
		}
	}
	out := make(vec.Bitmap, vec.BitmapWords(n))
	for i := 0; i < n; i++ {
		if src.Get(from + i) {
			out.Set(i)
		}
	}

	return out
}

func sliceStrBytesWrapped(src *strBytes, from, to int) strBytes {
	n := to - from
	base := src.offset(from)
	endOff := src.offset(to)
	data := src.data[base:endOff]
	ends := make([]uint32, n+1)
	var wraps []int
	for i := 0; i <= n; i++ {
		off := src.offset(from+i) - base
		ends[i] = uint32(off)
		for uint64(len(wraps)) < off>>32 {
			wraps = append(wraps, i)
		}
	}

	return strBytes{ends: ends, wraps: wraps, data: data}
}

// Value returns the value at a row and column.
func (r *Result) Value(row, col int) Value {
	c := &r.Columns[col]
	kind := c.Kind
	if c.Kinds != nil {
		kind = c.Kinds[row]
	}
	if !c.values.IsValid(row) {
		return Value{}
	}
	switch kind {
	case vec.KindBool:
		return Value{Kind: kind, Bool: c.values.Bools.Get(row)}
	case vec.KindInt:
		return Value{Kind: kind, Int: c.values.Ints[row]}
	case vec.KindFloat:
		return Value{Kind: kind, Float: c.values.Floats[row]}
	case vec.KindString, vec.KindVariant:
		return Value{Kind: kind, Bytes: c.strs.bytes(row)}
	case vec.KindNull:
		return Value{Kind: kind}
	}

	return Value{}
}

// Row appends the values of a row to dst.
func (r *Result) Row(row int, dst []Value) []Value {
	for col := range r.Columns {
		dst = append(dst, r.Value(row, col))
	}

	return dst
}

// kindMixed marks a colVec whose rows differ in kind.
const kindMixed vec.Kind = 0xFF

// strBytes holds the bytes of the string and variant rows of a column: row
// i is data from offset i to offset i+1. Offset j is ends[j] plus 4 GiB for
// each of wraps at or before j, so an offset takes 4 bytes while the bytes
// of a column may pass 4 GiB. A row that is not a string is empty.
type strBytes struct {
	// ends holds an offset more than there are rows, the first 0, or none
	// while no row is a string.
	ends []uint32
	// wraps holds the first offset at or past each multiple of 4 GiB, in
	// order.
	wraps []int
	data  []byte
}

// offset returns offset j in data.
func (s *strBytes) offset(j int) uint64 {
	o := uint64(s.ends[j])
	for _, w := range s.wraps {
		if w > j {
			break
		}
		o += 1 << 32
	}

	return o
}

// bytes returns the bytes of row i.
func (s *strBytes) bytes(i int) []byte {
	start, end := uint64(s.ends[i]), uint64(s.ends[i+1])
	for _, w := range s.wraps {
		if w > i+1 {
			break
		}
		if w <= i {
			start += 1 << 32
		}
		end += 1 << 32
	}

	return s.data[start:end]
}

// wrap records that offset j is at o, adding j to wraps for each multiple of
// 4 GiB that it is the first to reach.
func (s *strBytes) wrap(j int, o uint64) {
	for uint64(len(s.wraps)) < o>>32 {
		s.wraps = append(s.wraps, j)
	}
}

// colVec is a column being built, one value per row, of any kinds.
type colVec struct {
	// kinds holds the kind of each row, KindAny for a null.
	kinds []vec.Kind
	// ints holds integers and booleans; like floats it is either unused or
	// as long as kinds.
	ints   []int64
	floats []float64
	strBytes
	// kind is the kind of every row, KindAny while there is none, or
	// kindMixed.
	kind vec.Kind
	// keys, when set, makes the column a view of one value of the encoded
	// keys that a table numbers: value part of parts, for rows rows.
	keys                 *vec.ByteTable
	part, parts, keyBase int
	rows                 int
	// isConst, when set, makes the column a view of constVal repeated rows
	// times without allocating per-row buffers.
	isConst  bool
	constVal Value
}

func (c *colVec) reset() {
	c.kinds, c.ints, c.floats, c.ends, c.wraps, c.data = c.kinds[:0], c.ints[:0], c.floats[:0], c.ends[:0], c.wraps[:0], c.data[:0]
	c.kind, c.keys, c.isConst, c.constVal = KindAny, nil, false, Value{}
}

// view makes the column the values that the keys of table hold at part.
func (c *colVec) view(table *vec.ByteTable, base, part, parts, rows int) {
	c.reset()
	c.keyBase = base
	c.kind, c.keys, c.part, c.parts, c.rows = kindMixed, table, part, parts, rows
}

// viewConst makes the column a lazy view of v repeated rows times.
func (c *colVec) viewConst(v Value, rows int) {
	c.reset()
	c.kind, c.isConst, c.constVal, c.rows = kindMixed, true, v, rows
}

// fillConst materializes n copies of v into c.
func (c *colVec) fillConst(v Value, n int) {
	switch v.Kind {
	case vec.KindInt:
		out := c.bulkInts(n)
		for i := range out {
			out[i] = v.Int
		}
	case vec.KindFloat:
		out := c.bulkFloats(n)
		for i := range out {
			out[i] = v.Float
		}
	default:
		c.reset()
		c.reserve(n, n*len(v.Bytes))
		for i := 0; i < n; i++ {
			c.appendValue(v)
		}
	}
}

func (c *colVec) len() int {
	if c.keys != nil || c.isConst {
		return c.rows
	}

	return len(c.kinds)
}

func (c *colVec) held() int {
	return used(c.kinds) + 8*used(c.ints) + 8*used(c.floats) + 4*used(c.ends) + 8*used(c.wraps) + used(c.data)
}

// push adds a row of kind and keeps the buffers in use aligned.
func (c *colVec) push(kind vec.Kind) {
	switch {
	case len(c.kinds) == 0:
		c.kind = kind
	case c.kind != kind:
		c.kind = kindMixed
	}
	c.kinds = append(c.kinds, kind)
	if len(c.ints) != 0 {
		c.ints = append(c.ints, 0)
	}
	if len(c.floats) != 0 {
		c.floats = append(c.floats, 0)
	}
	if len(c.ends) != 0 {
		// data ends at the last offset, so this one reaches no new
		// multiple of 4 GiB.
		c.ends = append(c.ends, uint32(len(c.data)))
	}
}

func (c *colVec) appendNull() { c.push(KindAny) }

// appendPresentNull adds a row that holds a null, as a field of a stored
// row can; appendNull adds one that holds nothing.
func (c *colVec) appendPresentNull() { c.push(vec.KindNull) }

func (c *colVec) appendInt(kind vec.Kind, v int64) {
	c.push(kind)
	n := len(c.kinds)
	if len(c.ints) != n {
		c.ints = append(c.ints, make([]int64, n-len(c.ints))...)
	}
	c.ints[n-1] = v
}

func (c *colVec) appendFloat(v float64) {
	c.push(vec.KindFloat)
	n := len(c.kinds)
	if len(c.floats) != n {
		c.floats = append(c.floats, make([]float64, n-len(c.floats))...)
	}
	c.floats[n-1] = v
}

func (c *colVec) appendBytes(kind vec.Kind, v []byte) {
	c.push(kind)
	n := len(c.kinds)
	if len(c.ends) != n+1 {
		c.ends = append(c.ends, make([]uint32, n+1-len(c.ends))...)
	}
	c.data = append(c.data, v...)
	c.ends[n] = uint32(len(c.data))
	c.wrap(n, uint64(len(c.data)))
}

func (c *colVec) appendValue(v Value) {
	switch v.Kind {
	case vec.KindBool:
		b := int64(0)
		if v.Bool {
			b = 1
		}
		c.appendInt(vec.KindBool, b)
	case vec.KindInt:
		c.appendInt(vec.KindInt, v.Int)
	case vec.KindFloat:
		c.appendFloat(v.Float)
	case vec.KindString, vec.KindVariant:
		c.appendBytes(v.Kind, v.Bytes)
	case vec.KindNull:
		c.appendPresentNull()
	default:
		c.appendNull()
	}
}

// bulkInts makes the column n integers and returns them to be filled.
func (c *colVec) bulkInts(n int) []int64 {
	c.reset()
	c.kinds = sized(c.kinds, n)
	for i := range c.kinds {
		c.kinds[i] = vec.KindInt
	}
	c.ints = sized(c.ints, n)
	c.kind = vec.KindInt

	return c.ints
}

// bulkFloats makes the column n floats and returns them to be filled.
func (c *colVec) bulkFloats(n int) []float64 {
	c.reset()
	c.kinds = sized(c.kinds, n)
	for i := range c.kinds {
		c.kinds[i] = vec.KindFloat
	}
	c.floats = sized(c.floats, n)
	c.kind = vec.KindFloat

	return c.floats
}

// bulkStrings copies n strings from src (at idx when non-nil) into c in
// two passes with a single buffer resize instead of per-row appendBytes calls.
// Handles both dense (src.Valid == nil) and nullable (src.Valid != nil) columns.
func (c *colVec) bulkStrings(src *vec.Column, n int, idx []uint32) {
	c.reset()
	if n == 0 {
		return
	}
	valid := src.Valid
	if valid == nil {
		c.bulkStringsDense(src, n, idx)
		return
	}
	// Nullable string column fast path: precompute total bytes in one pass so
	// kinds, ends, and data resize at most once.
	switch src.Layout {
	case vec.Const:
		val := src.DictValue(0)
		var present int
		if idx == nil {
			for i := 0; i < n; i++ {
				if valid.Get(i) {
					present++
				}
			}
		} else {
			for _, r := range idx[:n] {
				if valid.Get(int(r)) {
					present++
				}
			}
		}
		total := uint64(present) * uint64(len(val))
		if total >= 1<<32 {
			c.bulkStringsSlow(src, n, idx)
			return
		}
		c.kinds = sized(c.kinds, n)
		c.ends = sized(c.ends, n+1)
		c.data = sized(c.data, int(total))
		c.ends[0] = 0
		off := 0
		hasNull := present < n
		if idx == nil {
			for i := 0; i < n; i++ {
				if valid.Get(i) {
					c.kinds[i] = vec.KindString
					off += copy(c.data[off:], val)
				} else {
					c.kinds[i] = KindAny
				}
				c.ends[i+1] = uint32(off)
			}
		} else {
			for i, r := range idx[:n] {
				if valid.Get(int(r)) {
					c.kinds[i] = vec.KindString
					off += copy(c.data[off:], val)
				} else {
					c.kinds[i] = KindAny
				}
				c.ends[i+1] = uint32(off)
			}
		}
		if hasNull {
			if present == 0 {
				c.kind = KindAny
			} else {
				c.kind = kindMixed
			}
		} else {
			c.kind = vec.KindString
		}
		return
	case vec.Flat:
		srcEnds := src.Offsets
		data := src.Data
		var total uint64
		present := 0
		if idx == nil {
			for i := 0; i < n; i++ {
				if valid.Get(i) {
					present++
					total += uint64(srcEnds[i+1] - srcEnds[i])
				}
			}
		} else {
			for _, r := range idx[:n] {
				if valid.Get(int(r)) {
					present++
					total += uint64(srcEnds[r+1] - srcEnds[r])
				}
			}
		}
		if total >= 1<<32 {
			c.bulkStringsSlow(src, n, idx)
			return
		}
		c.kinds = sized(c.kinds, n)
		c.ends = sized(c.ends, n+1)
		c.data = sized(c.data, int(total))
		c.ends[0] = 0
		off := 0
		if idx == nil {
			for i := 0; i < n; i++ {
				if valid.Get(i) {
					c.kinds[i] = vec.KindString
					off += copy(c.data[off:], data[srcEnds[i]:srcEnds[i+1]])
				} else {
					c.kinds[i] = KindAny
				}
				c.ends[i+1] = uint32(off)
			}
		} else {
			for i, r := range idx[:n] {
				if valid.Get(int(r)) {
					c.kinds[i] = vec.KindString
					off += copy(c.data[off:], data[srcEnds[r]:srcEnds[r+1]])
				} else {
					c.kinds[i] = KindAny
				}
				c.ends[i+1] = uint32(off)
			}
		}
		switch {
		case present == n:
			c.kind = vec.KindString
		case present == 0:
			c.kind = KindAny
		default:
			c.kind = kindMixed
		}
		return
	case vec.Dict:
		srcEnds := src.Offsets
		data := src.Data
		var total uint64
		present := 0
		if len(src.Codes8) != 0 {
			codes := src.Codes8
			if idx == nil {
				for i := 0; i < n; i++ {
					if valid.Get(i) {
						present++
						code := codes[i]
						total += uint64(srcEnds[uint32(code)+1] - srcEnds[code])
					}
				}
			} else {
				for _, r := range idx[:n] {
					if valid.Get(int(r)) {
						present++
						code := codes[r]
						total += uint64(srcEnds[uint32(code)+1] - srcEnds[code])
					}
				}
			}
			if total >= 1<<32 {
				c.bulkStringsSlow(src, n, idx)
				return
			}
			c.kinds = sized(c.kinds, n)
			c.ends = sized(c.ends, n+1)
			c.data = sized(c.data, int(total))
			c.ends[0] = 0
			off := 0
			if idx == nil {
				for i := 0; i < n; i++ {
					if valid.Get(i) {
						c.kinds[i] = vec.KindString
						code := codes[i]
						off += copy(c.data[off:], data[srcEnds[code]:srcEnds[uint32(code)+1]])
					} else {
						c.kinds[i] = KindAny
					}
					c.ends[i+1] = uint32(off)
				}
			} else {
				for i, r := range idx[:n] {
					if valid.Get(int(r)) {
						c.kinds[i] = vec.KindString
						code := codes[r]
						off += copy(c.data[off:], data[srcEnds[code]:srcEnds[uint32(code)+1]])
					} else {
						c.kinds[i] = KindAny
					}
					c.ends[i+1] = uint32(off)
				}
			}
		} else {
			codes := src.Codes16
			if idx == nil {
				for i := 0; i < n; i++ {
					if valid.Get(i) {
						present++
						code := codes[i]
						total += uint64(srcEnds[uint32(code)+1] - srcEnds[code])
					}
				}
			} else {
				for _, r := range idx[:n] {
					if valid.Get(int(r)) {
						present++
						code := codes[r]
						total += uint64(srcEnds[uint32(code)+1] - srcEnds[code])
					}
				}
			}
			if total >= 1<<32 {
				c.bulkStringsSlow(src, n, idx)
				return
			}
			c.kinds = sized(c.kinds, n)
			c.ends = sized(c.ends, n+1)
			c.data = sized(c.data, int(total))
			c.ends[0] = 0
			off := 0
			if idx == nil {
				for i := 0; i < n; i++ {
					if valid.Get(i) {
						c.kinds[i] = vec.KindString
						code := codes[i]
						off += copy(c.data[off:], data[srcEnds[code]:srcEnds[uint32(code)+1]])
					} else {
						c.kinds[i] = KindAny
					}
					c.ends[i+1] = uint32(off)
				}
			} else {
				for i, r := range idx[:n] {
					if valid.Get(int(r)) {
						c.kinds[i] = vec.KindString
						code := codes[r]
						off += copy(c.data[off:], data[srcEnds[code]:srcEnds[uint32(code)+1]])
					} else {
						c.kinds[i] = KindAny
					}
					c.ends[i+1] = uint32(off)
				}
			}
		}
		switch {
		case present == n:
			c.kind = vec.KindString
		case present == 0:
			c.kind = KindAny
		default:
			c.kind = kindMixed
		}
		return
	default:
		c.bulkStringsSlow(src, n, idx)
	}
}

func (c *colVec) bulkStringsSlow(src *vec.Column, n int, idx []uint32) {
	for j := 0; j < n; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		if !src.IsValid(r) {
			c.appendNull()
			continue
		}
		c.appendBytes(vec.KindString, src.Bytes(r))
	}
}

func (c *colVec) bulkStringsDense(src *vec.Column, n int, idx []uint32) {
	switch src.Layout {
	case vec.Const:
		val := src.DictValue(0)
		total := uint64(n) * uint64(len(val))
		if total >= 1<<32 {
			for i := 0; i < n; i++ {
				c.appendBytes(vec.KindString, val)
			}
			return
		}
		c.kinds = sized(c.kinds, n)
		for i := range c.kinds {
			c.kinds[i] = vec.KindString
		}
		c.kind = vec.KindString
		c.ends = sized(c.ends, n+1)
		c.data = sized(c.data, int(total))
		c.ends[0] = 0
		off := 0
		for i := 0; i < n; i++ {
			off += copy(c.data[off:], val)
			c.ends[i+1] = uint32(off)
		}
		return
	case vec.Flat:
		if idx == nil {
			srcEnds := src.Offsets[:n+1]
			total := uint64(srcEnds[n])
			c.kinds = sized(c.kinds, n)
			for i := range c.kinds {
				c.kinds[i] = vec.KindString
			}
			c.kind = vec.KindString
			c.ends = sized(c.ends, n+1)
			copy(c.ends, srcEnds)
			c.data = sized(c.data, int(total))
			copy(c.data, src.Data[:total])
			return
		}
		srcEnds := src.Offsets
		var total uint64
		for _, r := range idx[:n] {
			total += uint64(srcEnds[r+1] - srcEnds[r])
		}
		if total >= 1<<32 {
			for _, r := range idx[:n] {
				c.appendBytes(vec.KindString, src.Data[srcEnds[r]:srcEnds[r+1]])
			}
			return
		}
		c.kinds = sized(c.kinds, n)
		for i := range c.kinds {
			c.kinds[i] = vec.KindString
		}
		c.kind = vec.KindString
		c.ends = sized(c.ends, n+1)
		c.data = sized(c.data, int(total))
		c.ends[0] = 0
		off := 0
		data := src.Data
		for i, r := range idx[:n] {
			off += copy(c.data[off:], data[srcEnds[r]:srcEnds[r+1]])
			c.ends[i+1] = uint32(off)
		}
		return
	case vec.Dict:
		srcEnds := src.Offsets
		data := src.Data
		var total uint64
		if len(src.Codes8) != 0 {
			codes := src.Codes8
			if idx == nil {
				for _, code := range codes[:n] {
					total += uint64(srcEnds[uint32(code)+1] - srcEnds[code])
				}
			} else {
				for _, r := range idx[:n] {
					code := codes[r]
					total += uint64(srcEnds[uint32(code)+1] - srcEnds[code])
				}
			}
			if total >= 1<<32 {
				for j := 0; j < n; j++ {
					r := j
					if idx != nil {
						r = int(idx[j])
					}
					c.appendBytes(vec.KindString, src.DictValue(int(codes[r])))
				}
				return
			}
			c.kinds = sized(c.kinds, n)
			for i := range c.kinds {
				c.kinds[i] = vec.KindString
			}
			c.kind = vec.KindString
			c.ends = sized(c.ends, n+1)
			c.data = sized(c.data, int(total))
			c.ends[0] = 0
			off := 0
			if idx == nil {
				for i, code := range codes[:n] {
					off += copy(c.data[off:], data[srcEnds[code]:srcEnds[uint32(code)+1]])
					c.ends[i+1] = uint32(off)
				}
			} else {
				for i, r := range idx[:n] {
					code := codes[r]
					off += copy(c.data[off:], data[srcEnds[code]:srcEnds[uint32(code)+1]])
					c.ends[i+1] = uint32(off)
				}
			}
			return
		}
		codes := src.Codes16
		if idx == nil {
			for _, code := range codes[:n] {
				total += uint64(srcEnds[uint32(code)+1] - srcEnds[code])
			}
		} else {
			for _, r := range idx[:n] {
				code := codes[r]
				total += uint64(srcEnds[uint32(code)+1] - srcEnds[code])
			}
		}
		if total >= 1<<32 {
			for j := 0; j < n; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				c.appendBytes(vec.KindString, src.DictValue(int(codes[r])))
			}
			return
		}
		c.kinds = sized(c.kinds, n)
		for i := range c.kinds {
			c.kinds[i] = vec.KindString
		}
		c.kind = vec.KindString
		c.ends = sized(c.ends, n+1)
		c.data = sized(c.data, int(total))
		c.ends[0] = 0
		off := 0
		if idx == nil {
			for i, code := range codes[:n] {
				off += copy(c.data[off:], data[srcEnds[code]:srcEnds[uint32(code)+1]])
				c.ends[i+1] = uint32(off)
			}
		} else {
			for i, r := range idx[:n] {
				code := codes[r]
				off += copy(c.data[off:], data[srcEnds[code]:srcEnds[uint32(code)+1]])
				c.ends[i+1] = uint32(off)
			}
		}
		return
	default:
		for j := 0; j < n; j++ {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			c.appendBytes(vec.KindString, src.Bytes(r))
		}
	}
}

// truncate keeps the first n rows.
func (c *colVec) truncate(n int) {
	if c.keys != nil || c.isConst {
		c.rows = n

		return
	}
	c.kinds = c.kinds[:n]
	if len(c.ints) != 0 {
		c.ints = c.ints[:n]
	}
	if len(c.floats) != 0 {
		c.floats = c.floats[:n]
	}
	if len(c.ends) != 0 {
		c.ends = c.ends[:n+1]
		for len(c.wraps) != 0 && c.wraps[len(c.wraps)-1] > n {
			c.wraps = c.wraps[:len(c.wraps)-1]
		}
		c.data = c.data[:c.offset(n)]
	}
}

// setNull turns row i into a null.
func (c *colVec) setNull(i int) {
	c.kinds[i] = KindAny
	c.kind = kindMixed
}

// value returns row i; its bytes alias the column.
func (c *colVec) value(i int) Value {
	if c.isConst {
		return c.constVal
	}
	if c.keys != nil {
		return keyValue(c.keys.Key(c.keyBase+i), c.part, c.parts)
	}
	switch kind := c.kinds[i]; kind {
	case vec.KindBool:
		return Value{Kind: kind, Bool: c.ints[i] != 0}
	case vec.KindInt:
		return Value{Kind: kind, Int: c.ints[i]}
	case vec.KindFloat:
		return Value{Kind: kind, Float: c.floats[i]}
	case vec.KindString, vec.KindVariant:
		return Value{Kind: kind, Bytes: c.bytes(i)}
	case vec.KindNull:
		return Value{Kind: kind}
	}

	return Value{}
}

// appendFrom adds row i of src.
func (c *colVec) appendFrom(src *colVec, i int) {
	if src.keys != nil || src.isConst {
		c.appendValue(src.value(i))

		return
	}
	switch kind := src.kinds[i]; kind {
	case vec.KindBool, vec.KindInt:
		c.appendInt(kind, src.ints[i])
	case vec.KindFloat:
		c.appendFloat(src.floats[i])
	case vec.KindString, vec.KindVariant:
		c.appendBytes(kind, src.bytes(i))
	case vec.KindNull:
		c.appendPresentNull()
	default:
		c.appendNull()
	}
}

// appendAll adds every row of src.
// reserve makes room for rows more rows with bytes more bytes of strings, so
// that appending them grows the column once.
func (c *colVec) reserve(rows, bytes int) {
	c.kinds = slices.Grow(c.kinds, rows)
	if bytes > 0 {
		c.ends, c.data = slices.Grow(c.ends, len(c.kinds)+rows+1-len(c.ends)), slices.Grow(c.data, bytes)
	}
}

// reserveAll makes room in each column of dst for the rows that the sinks
// hold of it.
func reserveAll(dst []colVec, sinks []*sink) {
	for c := range dst {
		rows, bytes := 0, 0
		for _, s := range sinks {
			rows, bytes = rows+s.cols[c].len(), bytes+len(s.cols[c].data)
		}
		dst[c].reserve(rows, bytes)
	}
}

func (c *colVec) appendAll(src *colVec) {
	n := src.len()
	if n == 0 {
		return
	}
	if src.keys == nil && !src.isConst && c.len() == 0 && len(c.ints) == 0 && len(c.floats) == 0 && len(c.ends) == 0 {
		c.kinds = append(c.kinds[:0], src.kinds...)
		c.ints = append(c.ints[:0], src.ints...)
		c.floats = append(c.floats[:0], src.floats...)
		c.ends = append(c.ends[:0], src.ends...)
		c.wraps = append(c.wraps[:0], src.wraps...)
		c.data = append(c.data[:0], src.data...)
		c.kind = src.kind

		return
	}
	if src.keys == nil && !src.isConst && src.kind == vec.KindString && c.kind == vec.KindString && len(c.ends) == len(c.kinds)+1 {
		// Strings after strings move as one run of bytes.
		base, from := uint64(len(c.data)), len(c.kinds)
		c.kinds, c.data = append(c.kinds, src.kinds...), append(c.data, src.data...)
		for _, end := range src.ends[1:] {
			c.ends = append(c.ends, uint32(base)+end)
		}
		if uint64(len(c.data))>>32 != uint64(len(c.wraps)) {
			for j := 1; j <= n; j++ {
				c.wrap(from+j, base+src.offset(j))
			}
		}
		if len(c.ints) != 0 {
			c.ints = append(c.ints, make([]int64, n)...)
		}
		if len(c.floats) != 0 {
			c.floats = append(c.floats, make([]float64, n)...)
		}

		return
	}
	for i := 0; i < n; i++ {
		c.appendFrom(src, i)
	}
}

// column turns the built rows into a result column, which takes over their
// memory: c must not be appended to afterwards.
func (c *colVec) column(name string) Column {
	n := c.len()
	out := Column{Name: name, Kind: c.kind}
	v := &out.values
	v.Rows, v.Layout = n, vec.Flat
	nulls, bools := false, false
	seen := KindAny
	for _, k := range c.kinds {
		switch {
		case k == KindAny:
			nulls = true
		case seen == KindAny:
			seen = k
		case seen != k:
			seen = kindMixed
		}
		bools = bools || k == vec.KindBool
	}
	out.Kind = seen
	if seen == kindMixed || seen == KindAny {
		out.Kind = KindAny
		out.Kinds = slices.Clone(c.kinds)
	}
	v.Kind = out.Kind
	if nulls {
		v.Valid = make(vec.Bitmap, vec.BitmapWords(n))
		for i, k := range c.kinds {
			if k != KindAny {
				v.Valid.Set(i)
			}
		}
	}
	if len(c.ints) != 0 {
		v.Ints = c.ints
	}
	if bools {
		v.Bools = make(vec.Bitmap, vec.BitmapWords(n))
		for i, k := range c.kinds {
			if k == vec.KindBool && c.ints[i] != 0 {
				v.Bools.Set(i)
			}
		}
	}
	if len(c.floats) != 0 {
		v.Floats = c.floats
	}
	if len(c.ends) != 0 {
		out.strs = c.strBytes
	}

	return out
}
