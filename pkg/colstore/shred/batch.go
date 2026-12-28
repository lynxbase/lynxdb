package shred

import (
	"bytes"
	"errors"
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// RawPath holds the text of records that are not JSON objects.
	RawPath = "_raw"
	// RestPath holds the members that did not get a column of their own.
	RestPath = "_rest"

	// MaxRows is the most rows a block of a part takes, which keeps row
	// numbers inside it addressable with 16 bits.
	MaxRows = 1 << 16

	// MinColumns, DefaultMaxColumns, and MaxAllowedColumns bound configurable
	// per-batch column limits.
	MinColumns        = 256
	DefaultMaxColumns = 8192
	MaxAllowedColumns = 65536

	defaultMaxColumns = DefaultMaxColumns
	maxDepth          = 64
	indexThreshold    = 16
)

// Options configures how documents become rows.
type Options struct {
	// TargetBytes enables paged payloads for ingest and bounds column
	// reservations. Zero keeps Data contiguous for standalone builders.
	TargetBytes int
	// TimeField is the path whose value becomes the row timestamp: a
	// number of seconds, milliseconds, microseconds or nanoseconds since
	// the epoch, told apart by its size, or a date and a time of day as
	// text. TimeFields are further paths, tried in their order for a row
	// that has no time at the ones before.
	TimeField  string
	TimeFields []string
	// MaxColumns bounds the columns of one batch; members beyond it are
	// kept in the RestPath column.
	MaxColumns int
	// FoldIndexedAttributes folds flattened numbered-array paths
	// (<prefix>.<uint>[.<suffix>]) into a single KindVariant array at <prefix>.
	FoldIndexedAttributes bool
}

func (o Options) same(other Options) bool {
	return o.TargetBytes == other.TargetBytes && o.TimeField == other.TimeField && o.MaxColumns == other.MaxColumns &&
		o.FoldIndexedAttributes == other.FoldIndexedAttributes &&
		slices.Equal(o.TimeFields, other.TimeFields)
}

// Intake says what AddNDJSON does with the lines it does not keep as rows of
// their own.
type Intake struct {
	// Text keeps a line that is not a JSON object as a row of text instead
	// of reporting it.
	Text bool
	// Since is the least time of a row that is kept, in unix nanoseconds;
	// an older row is dropped and counted. Zero keeps every row.
	Since int64
}

// Batch is an append-only columnar buffer; one written as a block of a part
// holds at most MaxRows rows.
type Batch struct {
	Rows  int
	Times []int64 // unix nanoseconds per row
	Bytes int     // input bytes consumed

	slabs slabArena
	opts  Options
	cols  []*Column
	paths map[string]*Field
	root  *node

	// Merge cursors bind columns once and keep their pointers across resets.
	// While merging is set, cols[:bound] holds only this merge's columns in
	// discovery order so a prior pool owner's schema does not leak into output.
	merging bool
	bound   int32

	src []byte
	pos int

	// timeCols holds the columns of the time paths that the batch has met,
	// in the order they are tried, and timePaths the number of paths the
	// batch had when the others were last looked for.
	timeCols   []*Field
	timePaths  int
	sort       *sortScratch // held only while the batch is being sorted
	interleave *interleaveScratch
	seq        uint64
	rest       []byte
	restMark   int
	scratch    []byte
	elem       []byte

	// epoch counts the resets of the batch, and gatheredPaths lists the
	// paths for which a row of this epoch kept several values.
	epoch         uint64
	gatheredPaths []string
	// restLater holds the members that PutRest takes for the rest objects
	// of their rows, each ending where its entry says.
	restLater   []byte
	restEntries []restEntry
	// restSpilled counts committed field entries spilled to _rest since the
	// last Reset or TakeRestSpilled; restSpilledRow stages the current JSON row.
	restSpilled    int64
	restSpilledRow int64
	// folder folds numbered-array paths for the current JSON row when
	// Options.FoldIndexedAttributes is enabled.
	folder  *IndexedFolder
	foldKey []byte
	foldVal []byte
}

// Field is a path of a batch with the columns of its values, one per kind.
type Field struct {
	path   string
	byKind [vec.KindVariant + 1]*Column
	// last is the column that received this path's value in document seq,
	// and gathered is set when that value is the array of every value the
	// document held for the path.
	last     *Column
	seq      uint64
	gathered bool
	// gatheredIn is one more than the epoch of the batch whose
	// gatheredPaths lists the path, so that zero lists it in none.
	gatheredIn uint64
}

type node struct {
	key      string
	path     string
	ord      int
	plain    bool // key holds no quote and no backslash
	cols     *Field
	children []*node
	index    map[string]*node
}

// NewBatch returns an empty batch.
func NewBatch(opts Options) *Batch {
	if opts.MaxColumns <= 0 {
		opts.MaxColumns = defaultMaxColumns
	}
	b := &Batch{opts: opts}
	b.init()

	return b
}

func (b *Batch) init() {
	clear(b.cols)
	clear(b.timeCols)
	b.cols = b.cols[:0]
	b.bound = 0
	b.paths = make(map[string]*Field, 64)
	b.root = &node{}
	b.timeCols, b.timePaths = b.timeCols[:0], -1
}

// BeginMerge prepares an empty batch for writes through Col and CopyRows.
// Pooled columns are reused in the order this merge requests them, isolating
// path IDs and physical column order from earlier pool owners.
func (b *Batch) BeginMerge() {
	b.merging = true
	b.bound = 0
}

func (b *Batch) activeCols() []*Column {
	if b.merging {
		return b.cols[:b.bound]
	}

	return b.cols
}

// Columns returns every active column, including ones without values in this batch.
func (b *Batch) Columns() []*Column { return b.activeCols() }

// ColumnSize is the number of values and payload bytes a column held.
type ColumnSize struct {
	Path          string
	Kind          vec.Kind
	Values, Bytes int
	Sparse        bool
}

// Sizes appends the sizes of the columns that hold values, and the rows, to
// dst.
func (b *Batch) Sizes(dst []ColumnSize) []ColumnSize {
	dst = append(dst, ColumnSize{Values: b.Rows})
	for _, c := range b.cols {
		if c.Count > 0 {
			dst = append(dst, ColumnSize{c.Path, c.Kind, c.Count, c.base + len(c.Data), c.Sparse})
		}
	}

	return dst
}

// Reserve gives an empty batch room for the rows and the columns of sizes,
// as Sizes reported them, so that rows like those fill it without its
// buffers growing step by step. It lets go of room beyond twice that, which
// a batch kept for reuse would otherwise carry from its largest use on.
func (b *Batch) Reserve(sizes []ColumnSize) {
	if len(sizes) == 0 || b.Rows != 0 {
		return
	}
	for _, s := range sizes[1:] {
		if b.paths[s.Path] == nil && len(b.paths) >= b.opts.MaxColumns {
			continue
		}
		c := b.Col(s.Path, s.Kind)
		c.fitted = true
		if b.opts.TargetBytes > 0 {
			c.predict(s.Values, s.Bytes, s.Sparse)
		} else {
			c.reserve(s.Values, s.Sparse)
			if s.Kind == vec.KindString || s.Kind == vec.KindVariant {
				c.Data = fit(c.Data, s.Bytes)
			}
		}
	}
	for _, c := range b.cols {
		if !c.fitted {
			if b.opts.TargetBytes > 0 {
				c.Bools, c.Ints, c.Floats, c.Ends, c.RowIDs = nil, nil, nil, nil, nil
			} else {
				c.reserve(0, false)
				c.Data = fit(c.Data, 0)
			}
			c.hint = estimate{}
		}
		c.fitted = false
	}
	b.Times = fit(b.Times, b.boundHints(sizes[0].Values))
}

func (c *Column) reserve(n int, sparse bool) {
	switch c.Kind {
	case vec.KindBool:
		c.Bools = fit(c.Bools, n)
	case vec.KindInt:
		c.Ints = fit(c.Ints, n)
	case vec.KindFloat:
		c.Floats = fit(c.Floats, n)
	case vec.KindString, vec.KindVariant:
		c.Ends = fit(c.Ends, n)
	}
	if !sparse {
		n = 0
	}
	c.RowIDs = fit(c.RowIDs, n)
}

type estimate struct {
	values, bytes   int
	sparse, pending bool
}

func columnCost(kind vec.Kind, n, size int, sparse bool) int {
	if sparse {
		size += 4 * n
	}
	switch kind {
	case vec.KindBool:
		size += n
	case vec.KindInt, vec.KindFloat:
		size += 8 * n
	case vec.KindString, vec.KindVariant:
		size += 4 * n
	}
	return size
}

// Keep each field's share of the target, including offsets, sparse
// row IDs and payloads, even for compressed Parquet input.
func (b *Batch) boundHints(rows int) int {
	if b.opts.TargetBytes <= 0 {
		return rows
	}
	cost := 8 * rows
	for _, c := range b.cols {
		cost += columnCost(c.Kind, c.hint.values, c.hint.bytes, c.hint.sparse)
	}
	if cost <= b.opts.TargetBytes {
		return rows
	}
	scale := float64(b.opts.TargetBytes) / float64(cost)
	for _, c := range b.cols {
		c.hint.values = int(float64(c.hint.values) * scale)
		c.hint.bytes = int(float64(c.hint.bytes) * scale)
	}
	return int(float64(rows) * scale)
}

// Each observation contributes half the next estimate.
func (c *Column) predict(n, size int, sparse bool) {
	if c.hint.values != 0 {
		n = (c.hint.values + n) / 2
		size = (c.hint.bytes + size) / 2
	}
	c.hint = estimate{n, size, sparse, n > 0}
}

func (c *Column) prepare() {
	c.reserve(c.hint.values, c.hint.sparse)
	c.hint.pending = false
}

// slackRoom is the room a buffer keeps beyond twice what it is fitted to.
const slackRoom = 1024

// fit returns s emptied, with room for n elements and at most about twice
// that.
func fit[T any](s []T, n int) []T {
	if cap(s) < n || cap(s) > 2*n+slackRoom {
		return make([]T, 0, n)
	}

	return s[:0]
}

// Full reports whether the batch cannot take another row.
func (b *Batch) Full() bool { return b.Rows >= MaxRows }

// Reset drops the rows and keeps the learned paths and buffers. Once the
// paths fill half the budget and a quarter of the columns went unused, it
// forgets them all, so that the budget is spent on the paths of the rows to
// come and not on every path a long-lived batch has met.
func (b *Batch) Reset() {
	idle := 0
	if b.opts.TargetBytes > 0 && b.Rows != 0 {
		for _, c := range b.cols {
			c.predict(c.Count, c.base+len(c.Data), c.Sparse)
		}
		if cap(b.Times) > 2*b.boundHints(b.Rows)+slackRoom {
			b.Times = nil
		}
	}
	cols, paths := b.activeCols(), len(b.paths)
	if b.merging {
		// Unbound columns must not count as idle for this merge, unless total
		// retained pooled columns grow past the pool cap.
		paths = int(b.bound)
	}
	for _, c := range cols {
		if c.Count == 0 {
			idle++
		}
		c.reset()
	}
	if (paths > b.opts.MaxColumns/2 && 4*idle > len(cols)) || (b.merging && len(b.cols) > min(2*b.opts.MaxColumns, maxPooledColumns)) {
		b.init()
	}
	b.slabs.reset()
	if cap(b.elem) > slabSize {
		b.elem = nil
	}
	b.Rows = 0
	b.Times = b.Times[:0]
	b.Bytes = 0
	b.src = nil
	b.epoch++
	b.gatheredPaths = b.gatheredPaths[:0]
	b.restLater, b.restEntries = b.restLater[:0], b.restEntries[:0]
	b.restSpilled, b.restSpilledRow = 0, 0
	if b.folder != nil {
		b.folder.Reset()
	}
	b.foldKey, b.foldVal = b.foldKey[:0], b.foldVal[:0]
}

// RestSpilled returns the number of committed field entries spilled into
// RestPath in this batch since the last Reset or TakeRestSpilled.
func (b *Batch) RestSpilled() int64 { return b.restSpilled }

// TakeRestSpilled returns and resets the count of committed field entries
// spilled into RestPath.
func (b *Batch) TakeRestSpilled() int64 {
	n := b.restSpilled
	b.restSpilled = 0

	return n
}

const (
	maxRetainedBytes = 256 << 20
	maxPooledColumns = 2 * defaultMaxColumns
)

// Retained returns the capacity in bytes of the row and column buffers,
// including those kept across a Reset.
func (b *Batch) Retained() int {
	retained := cap(b.Times)*8 + len(b.slabs.pages)*slabSize + b.slabs.large + cap(b.slabs.pages)*8
	for _, c := range b.cols {
		retained += c.retained()
	}
	if b.folder != nil {
		retained += b.folder.Retained()
	}
	return retained
}

func (b *Batch) hasEnds64() bool {
	for _, c := range b.cols {
		if c.Ends64 != nil {
			return true
		}
	}

	return false
}

var batchPool = mem.Pool[Batch]{Reset: func(b *Batch) bool {
	if b.Retained() > maxRetainedBytes || len(b.cols) > min(2*b.opts.MaxColumns, maxPooledColumns) || b.hasEnds64() {
		b.slabs.reset()
		return false
	}
	b.merging = false
	b.Reset()

	return true
}}

// Get returns a pooled batch configured with opts.
func Get(opts Options) *Batch {
	if opts.MaxColumns <= 0 {
		opts.MaxColumns = defaultMaxColumns
	}
	b := batchPool.Get()
	if b.root == nil || !b.opts.same(opts) {
		b.opts = opts
		b.init()
	}

	return b
}

// Put returns b to the pool; the caller must not use it afterwards.
func Put(b *Batch) { batchPool.Put(b) }

func (b *Batch) newColumn(f *Field, kind vec.Kind) *Column {
	c := &Column{Path: f.path, Kind: kind, lastRow: -1, index: int32(len(b.cols))}
	if b.opts.TargetBytes > 0 && (kind == vec.KindString || kind == vec.KindVariant) {
		c.arena = &b.slabs
	}
	f.byKind[kind] = c
	b.cols = append(b.cols, c)
	return c
}

// put returns the column for a value of kind at the field, placed on the
// current row, which holds no value of the field yet: a value that follows
// another of the same field goes through gather.
func (b *Batch) put(f *Field, kind vec.Kind) *Column {
	return b.putAt(f, kind, b.Rows)
}

func (b *Batch) putAt(f *Field, kind vec.Kind, row int) *Column {
	c := f.byKind[kind]
	if c == nil {
		c = b.newColumn(f, kind)
	} else if c.hint.pending {
		c.prepare()
	}
	f.seq, f.last, f.gathered = b.seq, c, false
	c.place(row)

	return c
}

// holds reports whether row holds a value of the field already.
func (b *Batch) holds(f *Field, row int) bool {
	return f.seq == b.seq && f.last.lastRow == int32(row)
}

// gather returns the variant column of the field with the array of the
// values that row holds for it as its last value, open for one more: the
// caller appends the element and calls closeArray. A dotted key and a
// nested object that name one field, or a key repeated in an object, give a
// row several values of the field, and the row keeps them all in the order
// they came.
func (b *Batch) gather(f *Field, row int) *Column {
	vc := f.byKind[vec.KindVariant]
	if f.gathered {
		return vc
	}
	prev := f.last
	b.elem = appendElement(b.elem[:0], prev, prev.Count-1)
	prev.pop()
	if vc == nil {
		vc = b.newColumn(f, vec.KindVariant)
	}
	if f.gatheredIn != b.epoch+1 {
		f.gatheredIn = b.epoch + 1
		b.gatheredPaths = append(b.gatheredPaths, f.path)
	}
	if vc.hint.pending {
		vc.prepare()
	}
	vc.place(row)
	vc.room(arrayHeader + len(b.elem))
	vc.Data, _ = variant.BeginArray(vc.Data)
	vc.Data = append(vc.Data, b.elem...)
	vc.appendEnd(vc.base + len(vc.Data))
	f.last, f.gathered = vc, true

	return vc
}

// closeArray ends the array that gather opened after its new element.
func closeArray(vc *Column, value []byte) {
	start := int(vc.start(vc.Count-1)) - vc.base
	value = variant.End(value, arrayHeader)
	// A growing array may have moved. Only the unfinished value ever
	// crosses a page boundary, never the committed prefix.
	vc.Data = vc.Data[:start]
	vc.room(len(value))
	vc.Data = append(vc.Data, value...)
	vc.setLastEnd(vc.base + len(vc.Data))
}

// arrayHeader is the bytes of an array's tag and length.
const arrayHeader = 5

// appendElement appends value i of c as an element of a variant array.
func appendElement(dst []byte, c *Column, i int) []byte {
	switch c.Kind {
	case vec.KindNull:
		return variant.AppendNull(dst)
	case vec.KindBool:
		return variant.AppendBool(dst, c.Bools[i] != 0)
	case vec.KindInt:
		return variant.AppendInt(dst, c.Ints[i])
	case vec.KindFloat:
		return variant.AppendFloat(dst, c.Floats[i])
	case vec.KindString:
		return variant.AppendString(dst, c.Bytes(i))
	}

	return append(dst, c.Bytes(i)...)
}

func (b *Batch) field(path string) *Field {
	f := b.paths[path]
	if f == nil {
		f = &Field{path: path}
		b.paths[path] = f
	}

	return f
}

// nextKey returns the child of n at the hint when the object key at the
// cursor, past its opening quote, is that child's key, and moves past it
// and its closing quote; otherwise it returns nil and moves nothing.
func (b *Batch) nextKey(n *node, hint *int) *node {
	h := *hint
	if h >= len(n.children) {
		return nil
	}
	c := n.children[h]
	end := b.pos + len(c.key)
	// A key without quotes or backslashes matches its bytes as they are.
	if !c.plain || end >= len(b.src) || b.src[end] != '"' || string(b.src[b.pos:end]) != c.key {
		return nil
	}
	b.pos = end + 1
	*hint = h + 1

	return c
}

// child returns the node for key under n, or nil when the batch has no room
// for another path.
func (b *Batch) child(n *node, key []byte, hint *int) *node {
	ch := n.children
	// Documents of one source list their keys in the same order.
	if h := *hint; h < len(ch) && string(key) == ch[h].key {
		*hint = h + 1

		return ch[h]
	}
	if n.index != nil {
		if c, ok := n.index[string(key)]; ok {
			*hint = c.ord + 1

			return c
		}
	} else {
		for i, c := range ch {
			if string(key) == c.key {
				*hint = i + 1

				return c
			}
		}
	}
	if len(b.paths) >= b.opts.MaxColumns {
		return nil
	}
	c := &node{key: string(key), ord: len(ch), plain: bytes.IndexByte(key, '"') < 0 && bytes.IndexByte(key, '\\') < 0}
	if n.path == "" && n != b.root {
		c.path = "." + c.key
	} else if n == b.root {
		c.path = c.key
	} else {
		c.path = n.path + "." + c.key
	}
	c.cols = b.field(c.path)
	n.children = append(n.children, c)
	if n.index != nil {
		n.index[c.key] = c
	} else if len(n.children) > indexThreshold {
		n.index = make(map[string]*node, 2*len(n.children))
		for _, x := range n.children {
			n.index[x.key] = x
		}
	}
	*hint = c.ord + 1

	return c
}

// AddText appends a row holding text in the RawPath column.
func (b *Batch) AddText(text []byte, ts int64) {
	b.addText(text, ts, math.MinInt64)
}

// addText is AddText that reports false, and appends nothing, for a row
// before since.
func (b *Batch) addText(text []byte, ts, since int64) bool {
	if ts < since {
		return false
	}
	b.seq++
	c := b.put(b.field(RawPath), vec.KindString)
	c.push(text)
	b.Times = append(b.Times, ts)
	b.Bytes += len(text)
	b.Rows++

	return true
}

// ErrNotObject reports a document whose top-level value is not an object.
var ErrNotObject = errors.New("shred: document is not a JSON object")

// AddJSON appends one JSON object as a row timestamped ts, or by
// Options.TimeField when the document carries it, and leaves the batch
// unchanged on error.
func (b *Batch) AddJSON(doc []byte, ts int64) error {
	_, err := b.addJSON(doc, ts, math.MinInt64)

	return err
}

// addJSON is AddJSON that reports false, and leaves the batch unchanged, for
// a row whose time is before since.
func (b *Batch) addJSON(doc []byte, ts, since int64) (bool, error) {
	b.src, b.pos = doc, 0
	b.seq++
	b.skipSpace()
	if b.pos >= len(doc) || doc[b.pos] != '{' {
		return false, ErrNotObject
	}
	b.pos++
	err := b.object(b.root, 0)
	if err == nil {
		b.skipSpace()
		if b.pos != len(doc) {
			err = b.syntax("data after the document")
		}
	}
	if err != nil {
		b.rollback()

		return false, err
	}

	return b.endRow(ts, since, len(doc)), nil
}

// endRow completes the row whose values were just appended, or takes them
// back and reports false when the time of the row is before since.
func (b *Batch) endRow(ts, since int64, size int) bool {
	if b.opts.TimeField != "" || len(b.opts.TimeFields) != 0 {
		if t, ok := b.rowTime(); ok {
			ts = t
		}
	}
	if ts < since {
		b.rollback()

		return false
	}
	if b.folder != nil && b.folder.HasEntries() {
		b.folder.flushJSONRow(b)
	}
	if b.restMark != 0 {
		b.rest = variant.End(b.rest, b.restMark)
		c := b.put(b.field(RestPath), vec.KindVariant)
		c.push(b.rest)
		b.rest, b.restMark = b.rest[:0], 0
		b.restSpilled += b.restSpilledRow
		b.restSpilledRow = 0
	}
	b.Times = append(b.Times, ts)
	b.Bytes += size
	b.Rows++

	return true
}

func (b *Batch) rollback() {
	row := int32(b.Rows)
	for _, c := range b.cols {
		if c.lastRow == row {
			c.pop()
		}
	}
	b.rest, b.restMark = b.rest[:0], 0
	b.restSpilledRow = 0
	if b.folder != nil {
		b.folder.Reset()
	}
}

func (b *Batch) rowTime() (int64, bool) {
	if b.timePaths != len(b.paths) {
		// A path met since the last row may be one of the time paths.
		b.timePaths, b.timeCols = len(b.paths), b.timeCols[:0]
		if pc := b.paths[b.opts.TimeField]; pc != nil {
			b.timeCols = append(b.timeCols, pc)
		}
		for _, path := range b.opts.TimeFields {
			if pc := b.paths[path]; pc != nil {
				b.timeCols = append(b.timeCols, pc)
			}
		}
	}
	row := int32(b.Rows)
	for _, pc := range b.timeCols {
		if c := pc.byKind[vec.KindInt]; c != nil && c.lastRow == row {
			if t, ok := EpochNanosChecked(c.Ints[c.Count-1]); ok {
				return t, true
			}
		}
		if c := pc.byKind[vec.KindFloat]; c != nil && c.lastRow == row {
			if t, ok := EpochFloat(c.Floats[c.Count-1]); ok {
				return t, true
			}
		}
		if c := pc.byKind[vec.KindString]; c != nil && c.lastRow == row {
			if t, ok := ParseTime(c.Bytes(c.Count - 1)); ok {
				return t, true
			}
		}
	}

	return 0, false
}

// EpochNanos converts an epoch in seconds, milliseconds, microseconds or
// nanoseconds to nanoseconds, telling them apart by magnitude.
func EpochNanos(v int64) int64 {
	if ns, ok := EpochNanosChecked(v); ok {
		return ns
	}
	return v
}

// EpochNanosChecked converts an epoch in seconds, milliseconds, microseconds
// or nanoseconds to signed int64 nanoseconds, returning false when scaling
// would overflow the int64 nanosecond range.
func EpochNanosChecked(v int64) (int64, bool) {
	if v == math.MinInt64 {
		return math.MinInt64, true
	}
	abs := v
	if abs < 0 {
		abs = -abs
	}
	switch {
	case abs < 1e11:
		if abs > math.MaxInt64/1_000_000_000 {
			return 0, false
		}
		return v * 1_000_000_000, true
	case abs < 1e14:
		if abs > math.MaxInt64/1_000_000 {
			return 0, false
		}
		return v * 1_000_000, true
	case abs < 1e17:
		if abs > math.MaxInt64/1_000 {
			return 0, false
		}
		return v * 1_000, true
	}

	return v, true
}
