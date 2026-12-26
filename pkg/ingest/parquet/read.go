package parquet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Magic is the four bytes that start and end a Parquet file.
const Magic = "PAR1"

// MediaType is the media type of a Parquet file.
const MediaType = "application/vnd.apache.parquet"

// ErrUnreadable reports a file whose footer does not read.
var ErrUnreadable = errors.New("parquet: not a readable Parquet file")

// IsFileError reports whether err is about the file read rather than about
// where its rows went.
func IsFileError(err error) bool {
	var rg *RowGroupError

	return errors.As(err, &rg) || errors.Is(err, ErrUnreadable) || errors.Is(err, ErrSchema)
}

// IsParquet reports whether head, the first bytes of a file, starts a
// Parquet file.
func IsParquet(head []byte) bool {
	return len(head) >= len(Magic) && string(head[:len(Magic)]) == Magic
}

// Options says how the rows of a file become rows of batches.
type Options struct {
	// TimeFields name the fields whose value becomes the time of a row,
	// tried in their order: columns, or members of structs, outside lists
	// and maps. In a file that has none of them as a column, its first
	// timestamp column stands for them.
	TimeFields []string
	// Since is the least time of a row that is kept, in unix nanoseconds;
	// an older row is counted as expired. At is the time of a row that
	// carries none.
	Since, At int64
	// BinaryAsString reads a binary column without a string annotation as
	// UTF-8 text instead of hex.
	BinaryAsString bool
	// Fields limits the columns read to those that can give one of these
	// fields, the time fields aside; nil reads every column.
	Fields []string
	// Workers bounds the row groups read at once; zero means one per CPU.
	Workers int
	// RGStart and RGEnd optionally restrict reading to the half-open row-group
	// slice [RGStart, RGEnd). Zero RGEnd reads through the end of the file.
	RGStart, RGEnd int
	// OnRowGroupDone, when non-nil, is invoked after each row group finishes
	// decoding with its index, compressed bytes, accepted rows, and expired rows.
	OnRowGroupDone func(rgIndex int, compressedBytes int64, rows, expired int64)
	// Prefetch configures remote range coalescing and memory-bounded prefetching
	// when reading via ReadRemote.
	Prefetch *PrefetchConfig
}

// Sink takes the batches that Read fills; both methods are called from many
// goroutines at once.
type Sink interface {
	// Batch returns an empty batch.
	Batch() *shred.Batch
	// Put takes a filled batch, which Read does not use afterwards; an
	// error stops Read.
	Put(*shred.Batch) error
}

// Gate bounds the cores of a read: when a Sink is also a Gate, a goroutine
// of Read holds a core of it from Enter to Leave while it decodes rows, and
// never while it waits in Put.
type Gate interface {
	Enter()
	Leave()
}

// Summary tells what Read did with the rows of a file.
type Summary struct {
	// Rows is the number of rows put and Expired those dropped for being
	// older than Options.Since.
	Rows, Expired int64
	// Gathered lists, sorted, the fields for which a row had values under
	// a dotted name and a nested path, or under one key repeated, and kept
	// them all in an array.
	Gathered []string
	// Folded lists, sorted, the timestamp and date columns outside lists
	// whose every value is the time of its row cut to one unit, the
	// column's own or a coarser one up to a day: the column that gives
	// the time, and copies of it at a coarser unit.
	Folded []string
}

// RowGroupError reports the row group of a file where reading stopped.
type RowGroupError struct {
	RowGroup, RowGroups int
	Err                 error
}

func (e *RowGroupError) Error() string {
	return fmt.Sprintf("row group %d of %d: %v", e.RowGroup, e.RowGroups, e.Err)
}

func (e *RowGroupError) Unwrap() error { return e.Err }

// file is an open Parquet file and how its columns become fields.
type file struct {
	pf     *parquet.File
	osFile *os.File // non-nil on the local *os.File fast path for fadvise
	schema *schema
	opts   Options
	// times are the leaves tried for the time of a row, in order; groups
	// the sources of fields, and simple the groups of one simple source.
	times  []*node
	groups [][]*source
	leaves []*node // the leaves that groups read
}

// wantedColumnIndices returns the unique leaf column indices needed to decode
// all wanted fields and time columns.
func (f *file) wantedColumnIndices() []int {
	seen := make([]bool, len(f.schema.columns))
	out := make([]int, 0, len(f.leaves)+len(f.times))
	for _, leaf := range f.leaves {
		if !seen[leaf.column] {
			seen[leaf.column] = true
			out = append(out, leaf.column)
		}
	}
	for _, leaf := range f.times {
		if !seen[leaf.column] {
			seen[leaf.column] = true
			out = append(out, leaf.column)
		}
	}
	return out
}

func panicerrNew(p any) error { return panicerr.New(p) }

// Read reads the Parquet file of size bytes in r and puts its rows into
// batches taken from sink, on up to opts.Workers goroutines.
func Read(ctx context.Context, r io.ReaderAt, size int64, opts Options, sink Sink) (sum Summary, err error) {
	defer panicerr.Recover(&err)
	f, err := open(r, size, opts)
	if err != nil {
		return Summary{}, err
	}

	return f.read(ctx, sink)
}

// LocalFile is an opened local Parquet file that can be read whole or in
// row-group slices [RGStart, RGEnd) without re-parsing its footer.
type LocalFile struct {
	f *file
}

// OpenLocal opens a Parquet file from r (such as an *os.File) once for
// repeated sliced reads.
func OpenLocal(r io.ReaderAt, size int64, opts Options) (*LocalFile, error) {
	f, err := open(r, size, opts)
	if err != nil {
		return nil, err
	}
	return &LocalFile{f: f}, nil
}

// NumRowGroups returns the total number of row groups in lf.
func (lf *LocalFile) NumRowGroups() int {
	if lf == nil || lf.f == nil {
		return 0
	}
	return len(lf.f.pf.RowGroups())
}

// ReadLocal reads row groups [opts.RGStart, opts.RGEnd) (or all row groups
// when RGEnd <= RGStart) from lf into sink.
func ReadLocal(ctx context.Context, lf *LocalFile, opts Options, sink Sink) (sum Summary, err error) {
	defer panicerr.Recover(&err)
	if lf == nil || lf.f == nil {
		return Summary{}, ErrUnreadable
	}
	f := *lf.f
	f.opts = opts
	return f.read(ctx, sink)
}

// open reads the footer of a file. A damaged footer can make the library
// panic; the file then fails to open.
func open(r io.ReaderAt, size int64, opts Options) (f *file, err error) {
	defer func() {
		if p := recover(); p != nil {
			f, err = nil, fmt.Errorf("%w: %w", ErrUnreadable, panicerr.New(p))
		}
	}()
	fileOpts := []parquet.FileOption{
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
	}
	osFile, isOSFile := r.(*os.File)
	if isOSFile {
		fileOpts = append(fileOpts,
			parquet.OptimisticRead(true),
			parquet.ReadBufferSize(localReadBufferSize),
		)
	}
	pf, err := parquet.OpenFile(r, size, fileOpts...)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}

	f, err = prepare(pf, opts)
	if err != nil {
		return nil, err
	}
	if isOSFile {
		f.osFile = osFile
	}
	return f, nil
}

func prepare(pf *parquet.File, opts Options) (*file, error) {
	s, err := readSchema(pf.Metadata().Schema, opts.BinaryAsString)
	if err != nil {
		return nil, err
	}
	f := &file{pf: pf, schema: s, opts: opts}
	simple := map[string]*node{}
	var firstTime *node
	for _, src := range s.sources(nil, s.root) {
		if src.simple() {
			simple[src.n.path] = src.n
			if firstTime == nil && src.n.conv.isTime() {
				firstTime = src.n
			}
		}
	}
	for _, name := range opts.TimeFields {
		if n := simple[name]; n != nil && !slices.Contains(f.times, n) {
			f.times = append(f.times, n)
		}
	}
	if len(f.times) == 0 && firstTime != nil {
		f.times = append(f.times, firstTime)
	}
	var srcs []*source
	for _, src := range s.sources(nil, s.root) {
		// The time of a row is its _time; a column of that name that
		// gives it is not a field too.
		if src.n.path == part.TimePath && slices.Contains(f.times, src.n) {
			continue
		}
		if opts.Fields != nil && !wanted(src, opts.Fields) {
			continue
		}
		srcs = append(srcs, src)
	}
	f.groups = groups(srcs)
	for _, g := range f.groups {
		for _, src := range g {
			f.leaves = append(f.leaves, src.n.leaves...)
		}
	}

	return f, nil
}

func (f *file) read(ctx context.Context, sink Sink) (Summary, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rowGroups := f.pf.RowGroups()
	rgStart, rgEnd := clampRGRange(f.opts.RGStart, f.opts.RGEnd, len(rowGroups))
	if rgStart >= rgEnd {
		return Summary{}, nil
	}
	workers := f.opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	workers = min(workers, rgEnd-rgStart)
	var next atomic.Int64
	next.Store(int64(rgStart))
	var mu sync.Mutex
	var failed *RowGroupError
	var failedStopped bool
	var putErr error
	var panics panicerr.Group
	var filePanics []error
	stop := func(error) { cancel() }
	var sum Summary
	gathered := map[string]bool{}
	folds := make([]timestamp.Fold, len(f.schema.columns))
	metaRGs := f.pf.Metadata().RowGroups
	fail := func(g int, err error) {
		cancel()
		mu.Lock()
		defer mu.Unlock()
		if se, ok := errors.AsType[sinkError](err); ok {
			if putErr == nil {
				putErr = se.err
			}
			return
		}
		rg := &RowGroupError{RowGroup: g, RowGroups: len(rowGroups), Err: err}
		if _, ok := errors.AsType[*panicerr.Error](err); ok {
			filePanics = append(filePanics, rg)
			return
		}
		// Prefer the first damaged row group in the file to the stop of
		// another worker cancelled by that failure.
		stopped := errors.Is(err, context.Canceled)
		if failed == nil || !stopped && (failedStopped || g < failed.RowGroup) {
			failed, failedStopped = rg, stopped
		}
	}
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer panics.Recover(stop)
			w := newWorker(f, sink)
			for ctx.Err() == nil {
				g := int(next.Add(1) - 1)
				if g >= rgEnd {
					break
				}
				var rgCompressed int64
				if g < len(metaRGs) {
					rgCompressed = rowGroupByteBounds(&metaRGs[g], f.osFile)
				}
				prevRows, prevExpired := w.rows, w.expired
				if err := w.rowGroupWithReaders(ctx, rowGroups[g], nil, &panics, stop); err != nil {
					fail(g, err)
					break
				}
				if f.opts.OnRowGroupDone != nil {
					f.opts.OnRowGroupDone(g, rgCompressed, w.rows-prevRows, w.expired-prevExpired)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			sum.Rows += w.rows
			sum.Expired += w.expired
			for p := range w.gathered {
				gathered[p] = true
			}
			for i := range w.folds {
				folds[i] = folds[i].Intersect(w.folds[i])
			}
		}()
	}
	wg.Wait()
	if err := errors.Join(append(filePanics, panics.Err())...); err != nil {
		return sum, err
	}
	for p := range gathered {
		sum.Gathered = append(sum.Gathered, p)
	}
	sort.Strings(sum.Gathered)
	for _, leaf := range f.leaves {
		if unit, ok := leaf.conv.timeUnit(); ok && folds[leaf.column].Supports(unit) {
			sum.Folded = append(sum.Folded, leaf.path)
		}
	}
	sort.Strings(sum.Folded)
	switch {
	case putErr != nil:
		return sum, putErr
	case failed != nil:
		return sum, failed
	}

	return sum, nil
}

// sinkError is an error of Sink.Put.
type sinkError struct{ err error }

func (e sinkError) Error() string { return e.err.Error() }

// worker reads row groups one at a time.
type worker struct {
	f    *file
	sink Sink

	// cursors holds the cursor of each column that groups read, by column,
	// and timeCursors one per time leaf.
	cursors     []*cursor
	timeCursors []*cursor
	caches      []keyCache

	times    []int64
	have     []bool
	rowOf    []int32
	kept     []int64
	scratch  []byte
	path     []byte
	key      []byte
	size     int
	batch    *shred.Batch
	base     int
	rows     int64
	expired  int64
	gathered map[string]bool
	// folds tells, by column, whether the values of a time column outside
	// lists repeat the row times.
	folds []timestamp.Fold
}

// keyCache holds the field of each key of a map's dictionary, for a map of
// leaves whose keys come from a dictionary.
type keyCache struct {
	dict   parquet.Dictionary
	batch  *shred.Batch
	fields []*shred.Field
	// skip marks the keys whose fields Options.Fields does not ask for.
	skip []bool
}

func newWorker(f *file, sink Sink) *worker {
	return &worker{
		f: f, sink: sink,
		cursors:  make([]*cursor, len(f.schema.columns)),
		caches:   make([]keyCache, f.schema.maps),
		gathered: map[string]bool{},
		folds:    make([]timestamp.Fold, len(f.schema.columns)),
	}
}

// A malformed page can panic in the decoder. Only openColumns, window and
// checkEnd turn such panics into file errors. The sink and cleanup are
// covered separately so their failures never implicate the input.
func (w *worker) rowGroupWithReaders(ctx context.Context, rg parquet.RowGroup, readers []io.ReaderAt, panics *panicerr.Group, stop func(error)) error {
	defer w.release(panics, stop)
	rows, err := w.openColumns(rg, readers)
	if err != nil {
		return err
	}
	for done := 0; done < rows; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(rows-done, shred.MaxRows)
		w.batch = w.sink.Batch()
		if err := w.gatedWindow(n, panics, stop); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		b := w.batch
		for _, p := range b.Gathered() {
			w.gathered[p] = true
		}
		w.batch = nil
		if err := w.sink.Put(b); err != nil {
			return sinkError{err}
		}
		done += n
	}
	return w.checkEnd()
}

func (w *worker) release(panics *panicerr.Group, stop func(error)) {
	defer panics.Recover(stop)
	for i, c := range w.cursors {
		if c != nil {
			c.close(panics, stop)
			w.cursors[i] = nil
		}
	}
	for _, c := range w.timeCursors {
		c.close(panics, stop)
	}
	w.timeCursors = w.timeCursors[:0]
	if w.batch != nil {
		b := w.batch
		w.batch = nil
		b.Reset()
		_ = w.sink.Put(b)
	}
}

func (w *worker) openColumns(rg parquet.RowGroup, readers []io.ReaderAt) (rows int, err error) {
	defer panicerr.Recover(&err)
	chunks := rg.ColumnChunks()
	if len(chunks) != len(w.f.schema.columns) {
		return 0, fmt.Errorf("parquet: the row group has %d columns, the schema %d", len(chunks), len(w.f.schema.columns))
	}
	pagesFor := func(col int) parquet.Pages {
		if readers != nil && col < len(readers) && readers[col] != nil {
			if fcc, ok := chunks[col].(*parquet.FileColumnChunk); ok {
				return fcc.PagesFrom(readers[col])
			}
		}
		return chunks[col].Pages()
	}
	for _, leaf := range w.f.leaves {
		w.cursors[leaf.column] = newCursor(leaf, pagesFor(leaf.column), false)
	}
	for _, leaf := range w.f.times {
		w.timeCursors = append(w.timeCursors, newCursor(leaf, pagesFor(leaf.column), true))
	}
	return int(rg.NumRows()), nil
}

// rowGroupByteBounds computes the compressed byte span of rgMeta and advises
// the kernel (fadvise WILLNEED on Linux) when reading directly from an *os.File.
func rowGroupByteBounds(rgMeta *format.RowGroup, f *os.File) int64 {
	var minOff, maxEnd, total int64
	first := true
	for i := range rgMeta.Columns {
		sp, ok := columnChunkSpan(rgMeta, i)
		if !ok {
			continue
		}
		total += sp.Length()
		if first || sp.Start < minOff {
			minOff = sp.Start
		}
		if first || sp.End > maxEnd {
			maxEnd = sp.End
		}
		first = false
	}
	if !first && f != nil && maxEnd > minOff {
		fadviseWillNeed(f, minOff, maxEnd-minOff)
	}
	return total
}

func (w *worker) checkEnd() (err error) {
	defer panicerr.Recover(&err)
	for _, c := range w.cursors {
		if c == nil {
			continue
		}
		if _, _, more, err := c.peek(); err != nil || more {
			if err == nil {
				err = fmt.Errorf("column %s holds more values than the rows of its row group: %w", c.leaf.path, errCorrupt)
			}

			return err
		}
	}

	return nil
}

// gatedWindow is window holding a core of the sink when it is a Gate.
func (w *worker) gatedWindow(n int, panics *panicerr.Group, stop func(error)) (err error) {
	if g, ok := w.sink.(Gate); ok {
		g.Enter()
		defer panics.Recover(stop)
		defer g.Leave()
	}

	defer panicerr.Recover(&err)
	return w.window(n)
}

// window reads the next n rows of the row group into w.batch.
func (w *worker) window(n int) error {
	b := w.batch
	w.base, w.size = b.Rows, 0
	if err := w.rowTimes(n); err != nil {
		return err
	}
	dense := len(w.kept) == n
	for _, g := range w.f.groups {
		if len(g) == 1 && g[0].simple() {
			if err := w.fillSimple(w.cursors[g[0].n.column], n, dense); err != nil {
				return err
			}

			continue
		}
		if err := w.fillRows(g, n); err != nil {
			return err
		}
	}
	b.AppendRows(w.kept, w.size)
	w.rows += int64(len(w.kept))
	w.expired += int64(n - len(w.kept))

	return nil
}

// rowTimes sets the time of each of the next n rows, and w.rowOf to the row
// of the batch that each becomes, or -1 for a row older than Since.
func (w *worker) rowTimes(n int) error {
	w.times, w.have = grow(w.times, n), grow(w.have, n)
	clear(w.have)
	for _, c := range w.timeCursors {
		for r := 0; r < n; {
			if c.pos == c.n {
				if err := c.load(); err != nil {
					return err
				}
				if c.done {
					return fmt.Errorf("column %s ends before the rows of its row group: %w", c.leaf.path, errCorrupt)
				}
			}
			k := min(n-r, c.n-c.pos)
			for j := range k {
				present := c.defs == nil || int(c.defs[c.pos+j]) == c.leaf.defined
				if !present {
					continue
				}
				vi := c.value(c.vpos)
				c.vpos++
				if !w.have[r+j] && c.vals.bools[vi] == 1 {
					w.times[r+j], w.have[r+j] = c.vals.ints[vi], true
				}
			}
			c.pos += k
			r += k
		}
	}
	w.rowOf = grow(w.rowOf, n)
	w.kept = w.kept[:0]
	opts := &w.f.opts
	for r := range n {
		if !w.have[r] {
			w.times[r] = opts.At
		}
		if w.times[r] < opts.Since {
			w.rowOf[r] = -1

			continue
		}
		w.rowOf[r] = int32(len(w.kept))
		w.kept = append(w.kept, w.times[r])
	}

	return nil
}

// leafCols holds the columns that a leaf's values go to in a batch.
type leafCols struct {
	b    *shred.Batch
	path string
	cols [vec.KindVariant + 1]*shred.Column
}

func (lc *leafCols) col(kind vec.Kind) *shred.Column {
	if lc.cols[kind] == nil {
		lc.cols[kind] = lc.b.Col(lc.path, kind)
	}

	return lc.cols[kind]
}

// fillSimple appends the values of a leaf outside lists for the next n
// rows, a page's run of values at a time where every row has one.
func (w *worker) fillSimple(c *cursor, n int, dense bool) error {
	lc := leafCols{b: w.batch, path: c.leaf.path}
	var fd *timestamp.Fold
	if _, ok := c.conv.timeUnit(); ok && w.folds[c.leaf.column] != timestamp.NotFolded {
		fd = &w.folds[c.leaf.column]
	}
	for r := 0; r < n; {
		if c.pos == c.n {
			if err := c.load(); err != nil {
				return err
			}
			if c.done {
				return fmt.Errorf("column %s ends before the rows of its row group: %w", c.leaf.path, errCorrupt)
			}
		}
		k := min(n-r, c.n-c.pos)
		if dense && c.full && c.idx == nil {
			for j := 0; fd != nil && j < k && *fd != timestamp.NotFolded; j++ {
				addFold(fd, c.vals, c.vpos+j, w.times[r+j])
			}
			w.appendRun(&lc, w.base+r, c.vals, c.vpos, k)
			c.vpos += k
		} else {
			for j := range k {
				if !c.full && int(c.defs[c.pos+j]) != c.leaf.defined {
					continue
				}
				vi := c.value(c.vpos)
				c.vpos++
				if row := w.rowOf[r+j]; row >= 0 {
					if fd != nil && *fd != timestamp.NotFolded {
						addFold(fd, c.vals, vi, w.times[r+j])
					}
					w.appendOne(&lc, w.base+int(row), c.vals, vi)
				}
			}
		}
		c.pos += k
		r += k
	}

	return nil
}

// appendRun appends values from to from+k-1 of v for consecutive rows.
func (w *worker) appendRun(lc *leafCols, row int, v *values, from, k int) {
	switch v.out {
	case outInt:
		lc.col(vec.KindInt).AppendInts(row, v.ints[from:from+k])
		w.size += 8 * k
	case outFloat:
		lc.col(vec.KindFloat).AppendFloats(row, v.floats[from:from+k])
		w.size += 8 * k
	case outText:
		lc.col(vec.KindString).AppendByteRun(row, v.data, v.offs[from:from+k+1])
		w.size += int(v.offs[from+k] - v.offs[from])
	default:
		for i := range k {
			w.appendOne(lc, row+i, v, from+i)
		}
	}
}

// appendOne appends value vi of v at row.
func (w *worker) appendOne(lc *leafCols, row int, v *values, vi int) {
	switch v.out {
	case outInt:
		lc.col(vec.KindInt).AppendInt(row, v.ints[vi])
		w.size += 8
	case outFloat:
		lc.col(vec.KindFloat).AppendFloat(row, v.floats[vi])
		w.size += 8
	case outBool:
		lc.col(vec.KindBool).AppendBool(row, v.bools[vi] == 1)
		w.size++
	case outText:
		t := v.text(vi)
		lc.col(vec.KindString).AppendBytes(row, t)
		w.size += len(t)
	case outNumber:
		if v.big[vi] {
			w.scratch = variant.AppendNumber(w.scratch[:0], v.text(vi))
			lc.col(vec.KindVariant).AppendBytes(row, w.scratch)
		} else {
			lc.col(vec.KindInt).AppendInt(row, v.ints[vi])
		}
		w.size += 8
	}
}

// fillRows reads the next n rows of a group's sources row by row, each row
// from every source in the order of the schema, so that a row that gets two
// values of a field keeps them in that order.
func (w *worker) fillRows(g []*source, n int) error {
	b := w.batch
	fields := make([]*shred.Field, len(g))
	paths := make([][]byte, len(g))
	for i, src := range g {
		paths[i] = []byte(src.n.path)
		if src.n.shape != mapShape {
			fields[i] = b.FieldOf(paths[i])
		}
	}
	for r := range n {
		row := int(w.rowOf[r])
		if row < 0 {
			for _, src := range g {
				for _, leaf := range src.n.leaves {
					if err := w.cursors[leaf.column].skipRow(); err != nil {
						return err
					}
				}
			}

			continue
		}
		row += w.base
		b.NextRow()
		for i, src := range g {
			var err error
			switch src.n.shape {
			case leafShape:
				err = w.putLeaf(src.n, fields[i], paths[i], row)
			case listShape:
				err = w.putList(src.n, fields[i], paths[i], row)
			case mapShape:
				w.path = append(w.path[:0], src.n.path...)
				err = w.putMap(src.n, row)
			}
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// putLeaf takes the next value of a leaf and puts it at row in f, or in
// the row's rest object under path when f is nil.
func (w *worker) putLeaf(n *node, f *shred.Field, path []byte, row int) error {
	c := w.cursors[n.column]
	_, vi, err := c.next()
	if err != nil || vi < 0 {
		return err
	}
	w.put(f, path, row, c.vals, vi)

	return nil
}

// put puts value vi of v at row in f, or under path in the rest object.
func (w *worker) put(f *shred.Field, path []byte, row int, v *values, vi int) {
	b := w.batch
	if f == nil {
		w.scratch = appendVariant(w.scratch[:0], v, vi)
		b.PutRest(row, path, w.scratch)
		w.size += len(w.scratch)

		return
	}
	switch v.out {
	case outInt:
		b.PutInt(f, row, v.ints[vi])
		w.size += 8
	case outFloat:
		b.PutFloat(f, row, v.floats[vi])
		w.size += 8
	case outBool:
		b.PutBool(f, row, v.bools[vi] == 1)
		w.size++
	case outText:
		t := v.text(vi)
		b.PutString(f, row, t)
		w.size += len(t)
	case outNumber:
		if v.big[vi] {
			w.scratch = variant.AppendNumber(w.scratch[:0], v.text(vi))
			b.PutVariant(f, row, w.scratch)
		} else {
			b.PutInt(f, row, v.ints[vi])
		}
		w.size += 8
	}
}

// appendVariant appends value vi of v in the encoding of package variant.
func appendVariant(dst []byte, v *values, vi int) []byte {
	switch v.out {
	case outInt:
		return variant.AppendInt(dst, v.ints[vi])
	case outFloat:
		return variant.AppendFloat(dst, v.floats[vi])
	case outBool:
		return variant.AppendBool(dst, v.bools[vi] == 1)
	case outText:
		return variant.AppendString(dst, v.text(vi))
	}
	if v.big[vi] {
		return variant.AppendNumber(dst, v.text(vi))
	}

	return variant.AppendInt(dst, v.ints[vi])
}

// putList puts the next value of a list at row as an array.
func (w *worker) putList(n *node, f *shred.Field, path []byte, row int) error {
	var ok bool
	var err error
	w.scratch, ok, err = w.appendNode(w.scratch[:0], n)
	if err != nil || !ok {
		return err
	}
	if f == nil {
		w.batch.PutRest(row, path, w.scratch)
	} else {
		w.batch.PutVariant(f, row, w.scratch)
	}
	w.size += len(w.scratch)

	return nil
}

// putMap puts the entries of the next value of a map at row, each as the
// field named by w.path, the map's, and its key.
func (w *worker) putMap(n *node, row int) error {
	first := w.cursors[n.first.column]
	_, def, ok, err := first.peek()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("column %s ends before the rows of its row group: %w", n.first.path, errCorrupt)
	}
	if def < n.elem {
		return w.skipNode(n)
	}
	prefix := len(w.path)
	key, value := n.children[0], n.children[1]
	kc := w.cursors[key.column]
	cache := &w.caches[n.mapID]
	for {
		_, ki, err := kc.next()
		if err != nil {
			return err
		}
		if ki < 0 {
			// A map entry without a key has no field to go to.
			if err := w.skipNode(value); err != nil {
				return err
			}
		} else if value.shape == leafShape && kc.idx != nil {
			f, path, skip := w.cachedField(cache, kc, ki, prefix)
			if skip {
				_, _, err = w.cursors[value.column].next()
			} else {
				err = w.putLeaf(value, f, path, row)
			}
			if err != nil {
				return err
			}
		} else {
			w.path = appendKey(append(w.path[:prefix], '.'), kc.vals, ki)
			if w.f.wanted(w.path) {
				err = w.putNode(value, row)
			} else {
				w.scratch, _, err = w.appendNode(w.scratch[:0], value)
			}
			if err != nil {
				return err
			}
		}
		w.path = w.path[:prefix]
		rep, _, more, err := first.peek()
		if err != nil {
			return err
		}
		if !more || rep < n.rep {
			return nil
		}
	}
}

// cachedField returns the field of the key at index ki of the key column's
// dictionary under the map's path, which w.path holds to prefix, and the
// path when the batch has no room for it.
func (w *worker) cachedField(cache *keyCache, kc *cursor, ki, prefix int) (f *shred.Field, path []byte, skip bool) {
	if cache.dict != kc.dict || cache.batch != w.batch {
		cache.dict, cache.batch = kc.dict, w.batch
		cache.fields = grow(cache.fields, kc.dictVals.n)
		clear(cache.fields)
		cache.skip = grow(cache.skip, kc.dictVals.n)
		clear(cache.skip)
	}
	if f := cache.fields[ki]; f != nil {
		return f, nil, false
	}
	if cache.skip[ki] {
		return nil, nil, true
	}
	w.path = appendKey(append(w.path[:prefix], '.'), kc.vals, ki)
	if !w.f.wanted(w.path) {
		cache.skip[ki] = true

		return nil, nil, true
	}
	f = w.batch.FieldOf(w.path)
	cache.fields[ki] = f

	return f, w.path, false
}

// wanted reports whether a field under a map is one that Options.Fields
// asks for, or is under or above one of them.
func (f *file) wanted(path []byte) bool {
	if f.opts.Fields == nil {
		return true
	}
	for _, name := range f.opts.Fields {
		switch {
		case string(path) == name:
			return true
		case len(path) > len(name) && path[len(name)] == '.' && string(path[:len(name)]) == name:
			return true
		case len(name) > len(path) && name[len(path)] == '.' && name[:len(path)] == string(path):
			return true
		}
	}

	return false
}

// appendKey appends the text of a map key.
func appendKey(dst []byte, v *values, vi int) []byte {
	switch v.out {
	case outInt:
		return strconv.AppendInt(dst, v.ints[vi], 10)
	case outFloat:
		return variant.AppendJSONFloat(dst, v.floats[vi])
	case outBool:
		return strconv.AppendBool(dst, v.bools[vi] == 1)
	case outText:
		return append(dst, v.text(vi)...)
	}
	if v.big[vi] {
		return append(dst, v.text(vi)...)
	}

	return strconv.AppendInt(dst, v.ints[vi], 10)
}

// putNode puts the next value of a node inside a map at row, as the fields
// under w.path.
func (w *worker) putNode(n *node, row int) error {
	switch n.shape {
	case leafShape:
		return w.putLeaf(n, w.batch.FieldOf(w.path), w.path, row)
	case listShape:
		return w.putList(n, w.batch.FieldOf(w.path), w.path, row)
	case mapShape:
		return w.putMap(n, row)
	}
	_, def, ok, err := w.cursors[n.first.column].peek()
	if err != nil || !ok {
		return err
	}
	if def < n.defined {
		return w.skipNode(n)
	}
	prefix := len(w.path)
	for _, c := range n.children {
		w.path = append(append(w.path[:prefix], '.'), c.name...)
		if err := w.putNode(c, row); err != nil {
			return err
		}
	}
	w.path = w.path[:prefix]

	return nil
}

// skipNode takes the one entry of each leaf of a node that is null or
// empty where the cursors stand.
func (w *worker) skipNode(n *node) error {
	for _, leaf := range n.leaves {
		if _, _, err := w.cursors[leaf.column].next(); err != nil {
			return err
		}
	}

	return nil
}

// appendNode appends the next value of a node in the encoding of package
// variant, and reports false for a null, which it appends nothing for.
func (w *worker) appendNode(dst []byte, n *node) ([]byte, bool, error) {
	if n.shape == leafShape {
		c := w.cursors[n.column]
		_, vi, err := c.next()
		if err != nil || vi < 0 {
			return dst, false, err
		}

		return appendVariant(dst, c.vals, vi), true, nil
	}
	first := w.cursors[n.first.column]
	_, def, ok, err := first.peek()
	if err != nil {
		return dst, false, err
	}
	if !ok {
		return dst, false, fmt.Errorf("column %s ends before the rows of its row group: %w", n.first.path, errCorrupt)
	}
	if def < n.defined {
		return dst, false, w.skipNode(n)
	}
	switch n.shape {
	case structShape:
		dst, mark := variant.BeginObject(dst)
		for _, c := range n.children {
			at := len(dst)
			dst = variant.AppendKey(dst, []byte(c.name))
			var present bool
			if dst, present, err = w.appendNode(dst, c); err != nil {
				return dst, false, err
			}
			if !present {
				dst = dst[:at]
			}
		}

		return variant.End(dst, mark), true, nil
	case listShape:
		dst, mark := variant.BeginArray(dst)
		if def < n.elem {
			return variant.End(dst, mark), true, w.skipNode(n)
		}
		for {
			var present bool
			if dst, present, err = w.appendNode(dst, n.children[0]); err != nil {
				return dst, false, err
			}
			if !present {
				dst = variant.AppendNull(dst)
			}
			rep, _, more, err := first.peek()
			if err != nil {
				return dst, false, err
			}
			if !more || rep < n.rep {
				return variant.End(dst, mark), true, nil
			}
		}
	}
	dst, mark := variant.BeginObject(dst)
	if def < n.elem {
		return variant.End(dst, mark), true, w.skipNode(n)
	}
	key, value := n.children[0], n.children[1]
	kc := w.cursors[key.column]
	for {
		_, ki, err := kc.next()
		if err != nil {
			return dst, false, err
		}
		at := len(dst)
		present := false
		if ki >= 0 {
			w.key = appendKey(w.key[:0], kc.vals, ki)
			dst = variant.AppendKey(dst, w.key)
			if dst, present, err = w.appendNode(dst, value); err != nil {
				return dst, false, err
			}
		} else if err := w.skipNode(value); err != nil {
			return dst, false, err
		}
		if !present {
			dst = dst[:at]
		}
		rep, _, more, err := first.peek()
		if err != nil {
			return dst, false, err
		}
		if !more || rep < n.rep {
			return variant.End(dst, mark), true, nil
		}
	}
}
