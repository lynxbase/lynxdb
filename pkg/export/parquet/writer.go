package parquet

import (
	"context"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	pq "github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/compress"
	"github.com/lynxbase/parquet-go/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/export"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// encodeChunkRows bounds the per-column []parquet.Value scratch slice so
	// hot encoding loops stay resident in CPU L1/L2 cache.
	encodeChunkRows = 4096

	// defaultDictionaryMaxBytes caps per-column dictionary size before
	// parquet-go automatically falls back to PLAIN for high-cardinality columns.
	defaultDictionaryMaxBytes int64 = 8 << 20

	// Parquet definition levels for optional scalar and optional LIST columns.
	defNull         = 0
	defValue        = 1
	defListElemNull = 2
	defListElem     = 3
)

// Shared codec and page buffer pool singletons: parquet-go's zstd.Codec holds
// an internal sync.Pool of *zstd.Encoder (~20 MiB each), so sharing one Codec
// across all shard writers avoids allocating a fresh Zstd encoder per shard.
var (
	zstdExportCodec      = &zstd.Codec{Level: zstd.SpeedDefault, Concurrency: 1}
	exportPageBufferPool = pq.NewBufferPool()
	valBufPool           = sync.Pool{
		New: func() any {
			b := make([]pq.Value, encodeChunkRows)
			return &b
		},
	}
)

// ShardConfig configures ParquetShardWriter encoding and rollover behavior.
type ShardConfig struct {
	Compression     string   // zstd (default), snappy, uncompressed
	MaxFileSize     int64    // bytes before rolling to next shard; 0 disables rollover
	RowGroupRows    int64    // default 128K
	PageBufferSize  int      // default 256 KiB
	BloomColumns    []string // column names receiving XXH64 split-block Bloom filters
	SingleFile      bool     // disables rollover when writing a single concrete file
	UseDictionary   bool     // enable RLE dictionary encoding on string columns
	BloomBitsPerVal uint     // default 10 bits/value (~1% FPP)
}

func (c *ShardConfig) normalize() {
	if c.Compression == "" {
		c.Compression = export.CompressionZstd
	}
	if c.RowGroupRows <= 0 {
		c.RowGroupRows = export.DefaultRowGroupRows
	}
	if c.PageBufferSize <= 0 {
		c.PageBufferSize = export.DefaultPageBufferSize
	}
	if c.BloomBitsPerVal == 0 {
		c.BloomBitsPerVal = 10
	}
}

func codecFor(name string) (compress.Codec, error) {
	switch name {
	case "", export.CompressionZstd:
		return zstdExportCodec, nil
	case export.CompressionSnappy:
		return &pq.Snappy, nil
	case export.CompressionUncompressed:
		return &pq.Uncompressed, nil
	default:
		return nil, fmt.Errorf("%w: unsupported compression %q", export.ErrInvalidSpec, name)
	}
}

type countingWriter struct {
	w     io.Writer
	bytes int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.bytes += int64(n)
	return n, err
}

type textSpan struct {
	off uint32
	len uint32
}

// ShardWriter streams columnar *exec.Result and vec.Column batches directly
// into parquet-go ColumnWriters without row-map boxing, rolling shards at
// MaxFileSize and flushing row groups every RowGroupRows rows.
type ShardWriter struct {
	sink      export.Sink
	schema    *LockedSchema
	cfg       ShardConfig
	codec     compress.Codec
	pathFor   func(seq int) string
	seq       int
	part      export.PartWriter
	cw        countingWriter
	pw        *pq.Writer //nolint:staticcheck // GenericWriter builds unused row converters. ColumnWriters use the base Writer directly.
	cws       []*pq.ColumnWriter
	stream    *streamBuffers
	open      bool
	rgRows    int64
	shardRows int64
	totalRows int64
	committed []export.CommittedPart

	// Reusable per-shard scratch buffers (zero per-row allocations).
	valBufPtr  *[]pq.Value
	valBuf     []pq.Value
	textBuf    []byte
	spans      []textSpan
	colMap     []int
	dictValBuf []pq.Value
	bloomSet   map[string]struct{}
}

// One opportunistic pool, never a cache keyed by arbitrary query text.
// Only identical ordered schemas (including dictionary choices) can share
// parquet-go page buffers. Reset detaches the previous response writer.
var streamPool sync.Pool

type streamBuffers struct {
	schema *LockedSchema
	writer *pq.Writer //nolint:staticcheck // Reused through ColumnWriters, like ShardWriter.pw.
}

// NewStreamWriter writes one Zstd Parquet file with a resolved output schema.
func NewStreamWriter(dst io.Writer, schema ir.Schema, batch *exec.Result) (*ShardWriter, error) {
	const name = "results.parquet"
	cols := streamColumns(schema, batch)
	var buffers *streamBuffers
	if len(cols) <= 8 {
		buffers, _ = streamPool.Get().(*streamBuffers)
	}
	if buffers == nil || !slices.Equal(buffers.schema.Columns, cols) {
		buffers = &streamBuffers{schema: buildLockedSchema(cols)}
	}
	w, err := NewShardWriter(export.NewWriterSink(dst, name), buffers.schema, ShardConfig{SingleFile: true}, func(int) string { return name })
	if err != nil {
		return nil, err
	}
	w.stream = buffers
	w.pw = buffers.writer
	return w, nil
}

// NewShardWriter creates a streaming columnar Parquet shard writer.
func NewShardWriter(sink export.Sink, schema *LockedSchema, cfg ShardConfig, pathFor func(seq int) string) (*ShardWriter, error) {
	cfg.normalize()
	codec, err := codecFor(cfg.Compression)
	if err != nil {
		return nil, err
	}
	var bloomSet map[string]struct{}
	if len(cfg.BloomColumns) > 0 {
		bloomSet = make(map[string]struct{}, len(cfg.BloomColumns))
		for _, col := range cfg.BloomColumns {
			bloomSet[col] = struct{}{}
		}
	}
	vp := valBufPool.Get().(*[]pq.Value)
	return &ShardWriter{
		sink:      sink,
		schema:    schema,
		cfg:       cfg,
		codec:     codec,
		pathFor:   pathFor,
		valBufPtr: vp,
		valBuf:    *vp,
		colMap:    make([]int, len(schema.Columns)),
		bloomSet:  bloomSet,
	}, nil
}

// Schema returns the currently locked Parquet schema of this shard writer.
func (w *ShardWriter) Schema() *LockedSchema { return w.schema }

// CommittedParts returns all shards already committed by rollover or Close.
func (w *ShardWriter) CommittedParts() []export.CommittedPart { return w.committed }

// TotalRows returns the total number of rows written across all shards.
func (w *ShardWriter) TotalRows() int64 { return w.totalRows }

func (w *ShardWriter) ensureOpen(ctx context.Context) error {
	if w.open {
		return nil
	}
	relPath := w.pathFor(w.seq)
	part, err := w.sink.OpenPart(ctx, relPath)
	if err != nil {
		return err
	}
	w.part = part
	w.cw = countingWriter{w: part}

	if w.pw != nil {
		// Reuse the existing parquet.Writer and its column/dictionary
		// buffers across rolled shards of the same schema.
		w.pw.Reset(&w.cw)
		w.cws = w.pw.ColumnWriters()
		w.open = true
		w.rgRows = 0
		w.shardRows = 0
		return nil
	}

	opts := make([]pq.WriterOption, 0, 10)
	opts = append(opts,
		w.schema.Schema,
		pq.Compression(w.codec),
		pq.MaxRowsPerRowGroup(w.cfg.RowGroupRows),
		pq.PageBufferSize(w.cfg.PageBufferSize),
		// Underlying LocalFileSink (256 KiB bufio) and S3MultipartSink (16 MiB
		// pipe buffer) already buffer writes; disable parquet-go's extra buffer.
		pq.WriteBufferSize(0),
		pq.ColumnPageBuffers(exportPageBufferPool),
		pq.DictionaryMaxBytes(defaultDictionaryMaxBytes),
		pq.CreatedBy("lynxdb", buildinfo.Version, ""),
	)
	if len(w.bloomSet) > 0 {
		filters := make([]pq.BloomFilterColumn, 0, len(w.bloomSet))
		for _, spec := range w.schema.Columns {
			if _, ok := w.bloomSet[spec.Name]; ok && spec.Type != ColList && spec.Type != ColBool {
				filters = append(filters, pq.SplitBlockFilter(w.cfg.BloomBitsPerVal, spec.Name))
			}
		}
		if len(filters) > 0 {
			opts = append(opts, pq.BloomFilters(filters...))
		}
	}
	w.pw = pq.NewWriter(&w.cw, opts...)
	w.cws = w.pw.ColumnWriters()
	w.open = true
	w.rgRows = 0
	w.shardRows = 0
	return nil
}

// WriteBatch encodes all rows of batch directly into Parquet column writers.
func (w *ShardWriter) WriteBatch(ctx context.Context, batch *exec.Result) error {
	if batch == nil || batch.Rows == 0 {
		return nil
	}
	return w.writeExecRows(ctx, batch, nil)
}

// WriteBatchIndices encodes only the selected row indices from batch directly
// into Parquet column writers without copying intermediate row slices.
func (w *ShardWriter) WriteBatchIndices(ctx context.Context, batch *exec.Result, indices []uint32) error {
	if batch == nil || len(indices) == 0 {
		return nil
	}
	return w.writeExecRows(ctx, batch, indices)
}

func (w *ShardWriter) writeExecRows(ctx context.Context, batch *exec.Result, indices []uint32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	total := batch.Rows
	if indices != nil {
		total = len(indices)
	}
	if total == 0 {
		return nil
	}

	// Map locked schema columns to source batch columns once per batch.
	if len(w.colMap) < len(w.schema.Columns) {
		w.colMap = make([]int, len(w.schema.Columns))
	}
	for i := range w.schema.Columns {
		w.colMap[i] = -1
	}
	for srcIdx := range batch.Columns {
		if dstIdx, ok := w.schema.IndexByName[batch.Columns[srcIdx].Name]; ok {
			w.colMap[dstIdx] = srcIdx
		}
	}

	// Detect schema drift in later batches for sharded exports: if a scalar
	// column encounters an incompatible type, roll the shard and widen to ColText.
	if !w.cfg.SingleFile {
		if drifted := w.findSchemaDrift(batch); len(drifted) > 0 {
			if err := w.rollCurrentShard(ctx); err != nil {
				return err
			}
			for _, colIdx := range drifted {
				w.schema = w.schema.WidenColumn(colIdx)
			}
			// Schema changed, so allocate a fresh writer on next ensureOpen.
			w.pw = nil
			w.cws = nil
		}
	}

	for offset := 0; offset < total; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := w.ensureOpen(ctx); err != nil {
			return err
		}
		remRG := int(w.cfg.RowGroupRows - w.rgRows)
		if remRG <= 0 {
			if err := w.flushRowGroup(ctx); err != nil {
				return err
			}
			continue
		}
		chunk := min(encodeChunkRows, total-offset, remRG)
		var subIdx []uint32
		if indices != nil {
			subIdx = indices[offset : offset+chunk]
		}
		for c := range w.schema.Columns {
			spec := &w.schema.Columns[c]
			srcIdx := w.colMap[c]
			var src *exec.Column
			if srcIdx >= 0 {
				src = &batch.Columns[srcIdx]
			}
			if err := w.encodeExecColumnChunk(w.cws[c], spec, src, offset, chunk, subIdx); err != nil {
				return fmt.Errorf("column %q: %w", spec.Name, err)
			}
		}
		offset += chunk
		w.rgRows += int64(chunk)
		w.shardRows += int64(chunk)
		w.totalRows += int64(chunk)

		if w.rgRows >= w.cfg.RowGroupRows {
			if err := w.flushRowGroup(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

// WriteVecBatch encodes raw vec.Column slices (including Flat, Dict with
// Codes8/Codes16, and Const layouts) directly into Parquet column writers.
func (w *ShardWriter) WriteVecBatch(ctx context.Context, names []string, cols []vec.Column, rows int) error {
	if rows == 0 {
		return nil
	}
	if len(w.colMap) < len(w.schema.Columns) {
		w.colMap = make([]int, len(w.schema.Columns))
	}
	for i := range w.schema.Columns {
		w.colMap[i] = -1
	}
	for srcIdx, name := range names {
		if dstIdx, ok := w.schema.IndexByName[name]; ok {
			w.colMap[dstIdx] = srcIdx
		}
	}

	for offset := 0; offset < rows; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := w.ensureOpen(ctx); err != nil {
			return err
		}
		remRG := int(w.cfg.RowGroupRows - w.rgRows)
		if remRG <= 0 {
			if err := w.flushRowGroup(ctx); err != nil {
				return err
			}
			continue
		}
		chunk := min(encodeChunkRows, rows-offset, remRG)
		for c := range w.schema.Columns {
			spec := &w.schema.Columns[c]
			srcIdx := w.colMap[c]
			var src *vec.Column
			if srcIdx >= 0 && srcIdx < len(cols) {
				src = &cols[srcIdx]
			}
			if err := w.encodeVecColumnChunk(w.cws[c], spec, src, offset, chunk); err != nil {
				return fmt.Errorf("column %q: %w", spec.Name, err)
			}
		}
		offset += chunk
		w.rgRows += int64(chunk)
		w.shardRows += int64(chunk)
		w.totalRows += int64(chunk)

		if w.rgRows >= w.cfg.RowGroupRows {
			if err := w.flushRowGroup(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *ShardWriter) findSchemaDrift(batch *exec.Result) []int {
	var drifted []int
	for c := range w.schema.Columns {
		spec := &w.schema.Columns[c]
		if spec.Type == ColText {
			continue
		}
		srcIdx := w.colMap[c]
		if srcIdx < 0 {
			continue
		}
		src := &batch.Columns[srcIdx]
		if !isCompatibleKind(spec.Type, src) {
			drifted = append(drifted, c)
		}
	}
	return drifted
}

func isCompatibleKind(t ColumnType, src *exec.Column) bool {
	k := src.Kind
	if k == vec.KindNull {
		return true
	}
	switch t {
	case ColInt64:
		return k == vec.KindInt
	case ColTimestamp:
		return k == vec.KindInt || k == vec.KindString
	case ColDouble:
		if k == vec.KindFloat || k == vec.KindInt {
			return true
		}
		if k == exec.KindAny {
			for _, rk := range src.Kinds {
				if rk != exec.KindAny && rk != vec.KindNull && rk != vec.KindInt && rk != vec.KindFloat {
					return false
				}
			}
			return true
		}
		return false
	case ColBool:
		return k == vec.KindBool
	case ColString:
		return k == vec.KindString
	case ColList:
		return k == vec.KindVariant
	default:
		return true
	}
}

func (w *ShardWriter) flushRowGroup(ctx context.Context) error {
	if !w.open || w.rgRows == 0 {
		return nil
	}
	if err := w.pw.Flush(); err != nil {
		return err
	}
	w.rgRows = 0
	if !w.cfg.SingleFile && w.cfg.MaxFileSize > 0 && w.cw.bytes >= w.cfg.MaxFileSize {
		return w.rollCurrentShard(ctx)
	}
	return nil
}

func (w *ShardWriter) rollCurrentShard(ctx context.Context) error {
	if !w.open {
		return nil
	}
	w.open = false
	if err := w.pw.Close(); err != nil {
		_ = w.part.Abort(ctx)
		w.pw = nil
		w.cws = nil
		w.part = nil
		return err
	}
	committed, err := w.part.Commit(ctx)
	w.part = nil
	if err != nil {
		w.pw = nil
		w.cws = nil
		return err
	}
	committed.Rows = w.shardRows
	w.committed = append(w.committed, committed)
	w.seq++
	w.rgRows = 0
	w.shardRows = 0
	return nil
}

// WriteEmptyFile opens and closes an empty valid Parquet file with the locked
// schema so 0-row queries still produce a readable Parquet output.
func (w *ShardWriter) WriteEmptyFile(ctx context.Context) error {
	if err := w.ensureOpen(ctx); err != nil {
		return err
	}
	return w.rollCurrentShard(ctx)
}

// Close flushes and commits any open shard and returns all committed parts.
func (w *ShardWriter) Close(ctx context.Context) ([]export.CommittedPart, error) {
	defer w.releaseScratch()
	if w.open {
		if err := w.rollCurrentShard(ctx); err != nil {
			return w.committed, err
		}
	}
	if w.stream != nil && w.pw != nil && len(w.schema.Columns) <= 8 && w.totalRows <= export.DefaultRowGroupRows && w.cw.bytes <= 4<<20 {
		w.pw.Reset(io.Discard)
		w.stream.writer = w.pw
		streamPool.Put(w.stream)
		w.stream = nil
		w.pw = nil
		w.cws = nil
	}
	return w.committed, nil
}

// Abort immediately aborts any open uncommitted shard.
func (w *ShardWriter) Abort(ctx context.Context) error {
	defer w.releaseScratch()
	w.open = false
	w.pw = nil
	w.cws = nil
	if w.part != nil {
		p := w.part
		w.part = nil
		return p.Abort(ctx)
	}
	return nil
}

func (w *ShardWriter) releaseScratch() {
	if w.valBufPtr != nil {
		// Clear pointer fields inside pq.Value before returning to sync.Pool so
		// pooled buffers do not retain references to old string batch arenas.
		clear(*w.valBufPtr)
		valBufPool.Put(w.valBufPtr)
		w.valBufPtr = nil
		w.valBuf = nil
	}
}

func (w *ShardWriter) encodeExecColumnChunk(
	cw *pq.ColumnWriter,
	spec *ColumnSpec,
	src *exec.Column,
	offset int,
	n int,
	indices []uint32,
) error {
	colIdx := spec.Index
	nullVal := pq.Value{}.Level(0, defNull, colIdx)

	if src == nil || src.Kind == vec.KindNull {
		buf := w.valBuf[:n]
		for i := range n {
			buf[i] = nullVal
		}
		_, err := cw.WriteRowValues(buf)
		return err
	}

	switch spec.Type {
	case ColInt64:
		if src.Kind == vec.KindInt {
			return w.encodeInt64Fast(cw, src.Ints(), src.Valid(), offset, n, indices)
		}
		return w.encodeInt64Fallback(cw, src, offset, n, indices, colIdx)

	case ColTimestamp:
		if src.Kind == vec.KindInt {
			return w.encodeInt64Fast(cw, src.Ints(), src.Valid(), offset, n, indices)
		}
		return w.encodeTimestampFallback(cw, src, offset, n, indices, colIdx)

	case ColDouble:
		switch src.Kind {
		case vec.KindFloat:
			return w.encodeDoubleFast(cw, src.Floats(), src.Valid(), offset, n, indices)
		case vec.KindInt:
			return w.encodeIntAsDoubleFast(cw, src.Ints(), src.Valid(), offset, n, indices)
		default:
			return w.encodeDoubleFallback(cw, src, offset, n, indices, colIdx)
		}

	case ColBool:
		if src.Kind == vec.KindBool {
			return w.encodeBoolFast(cw, src.Bools(), src.Valid(), offset, n, indices)
		}
		return w.encodeBoolFallback(cw, src, offset, n, indices, colIdx)

	case ColString:
		if src.Kind == vec.KindString {
			return w.encodeStringFast(cw, src, offset, n, indices)
		}
		return w.encodeTextExec(cw, src, offset, n, indices, colIdx)

	case ColList:
		return w.encodeListExec(cw, spec.Elem, src, offset, n, indices, colIdx)

	default: // ColText
		return w.encodeTextExec(cw, src, offset, n, indices, colIdx)
	}
}

func (w *ShardWriter) encodeInt64Fast(
	cw *pq.ColumnWriter,
	ints []int64,
	valid vec.Bitmap,
	offset, n int,
	indices []uint32,
) error {
	buf := w.valBuf[:n]
	if n == 0 {
		return nil
	}
	_ = buf[n-1]
	if indices == nil {
		if valid == nil {
			src := ints[offset : offset+n]
			_ = src[n-1]
			for i, v := range src {
				buf[i] = pq.Int64Value(v)
				buf[i].SetDefinitionLevel(defValue)
			}
		} else {
			for i := range n {
				row := offset + i
				if valid.Get(row) {
					buf[i] = pq.Int64Value(ints[row])
					buf[i].SetDefinitionLevel(defValue)
				} else {
					buf[i] = pq.Value{}
				}
			}
		}
	} else {
		if valid == nil {
			for i, row := range indices {
				buf[i] = pq.Int64Value(ints[row])
				buf[i].SetDefinitionLevel(defValue)
			}
		} else {
			for i, row := range indices {
				r := int(row)
				if valid.Get(r) {
					buf[i] = pq.Int64Value(ints[r])
					buf[i].SetDefinitionLevel(defValue)
				} else {
					buf[i] = pq.Value{}
				}
			}
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeDoubleFast(
	cw *pq.ColumnWriter,
	floats []float64,
	valid vec.Bitmap,
	offset, n int,
	indices []uint32,
) error {
	buf := w.valBuf[:n]
	if n == 0 {
		return nil
	}
	_ = buf[n-1]
	if indices == nil {
		if valid == nil {
			src := floats[offset : offset+n]
			_ = src[n-1]
			for i, v := range src {
				buf[i] = pq.DoubleValue(v)
				buf[i].SetDefinitionLevel(defValue)
			}
		} else {
			for i := range n {
				row := offset + i
				if valid.Get(row) {
					buf[i] = pq.DoubleValue(floats[row])
					buf[i].SetDefinitionLevel(defValue)
				} else {
					buf[i] = pq.Value{}
				}
			}
		}
	} else {
		if valid == nil {
			for i, row := range indices {
				buf[i] = pq.DoubleValue(floats[row])
				buf[i].SetDefinitionLevel(defValue)
			}
		} else {
			for i, row := range indices {
				r := int(row)
				if valid.Get(r) {
					buf[i] = pq.DoubleValue(floats[r])
					buf[i].SetDefinitionLevel(defValue)
				} else {
					buf[i] = pq.Value{}
				}
			}
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeIntAsDoubleFast(
	cw *pq.ColumnWriter,
	ints []int64,
	valid vec.Bitmap,
	offset, n int,
	indices []uint32,
) error {
	buf := w.valBuf[:n]
	if n == 0 {
		return nil
	}
	_ = buf[n-1]
	if indices == nil {
		if valid == nil {
			src := ints[offset : offset+n]
			_ = src[n-1]
			for i, v := range src {
				buf[i] = pq.DoubleValue(float64(v))
				buf[i].SetDefinitionLevel(defValue)
			}
		} else {
			for i := range n {
				row := offset + i
				if valid.Get(row) {
					buf[i] = pq.DoubleValue(float64(ints[row]))
					buf[i].SetDefinitionLevel(defValue)
				} else {
					buf[i] = pq.Value{}
				}
			}
		}
	} else {
		for i, row := range indices {
			r := int(row)
			if valid == nil || valid.Get(r) {
				buf[i] = pq.DoubleValue(float64(ints[r]))
				buf[i].SetDefinitionLevel(defValue)
			} else {
				buf[i] = pq.Value{}
			}
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeBoolFast(
	cw *pq.ColumnWriter,
	bools vec.Bitmap,
	valid vec.Bitmap,
	offset, n int,
	indices []uint32,
) error {
	buf := w.valBuf[:n]
	if n == 0 {
		return nil
	}
	_ = buf[n-1]
	trueVal := pq.BooleanValue(true)
	trueVal.SetDefinitionLevel(defValue)
	falseVal := pq.BooleanValue(false)
	falseVal.SetDefinitionLevel(defValue)
	if indices == nil {
		if valid == nil {
			for i := range n {
				if bools.Get(offset + i) {
					buf[i] = trueVal
				} else {
					buf[i] = falseVal
				}
			}
		} else {
			for i := range n {
				row := offset + i
				if !valid.Get(row) {
					buf[i] = pq.Value{}
				} else if bools.Get(row) {
					buf[i] = trueVal
				} else {
					buf[i] = falseVal
				}
			}
		}
	} else {
		for i, row := range indices {
			r := int(row)
			if valid != nil && !valid.Get(r) {
				buf[i] = pq.Value{}
			} else if bools.Get(r) {
				buf[i] = trueVal
			} else {
				buf[i] = falseVal
			}
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeStringFast(
	cw *pq.ColumnWriter,
	src *exec.Column,
	offset, n int,
	indices []uint32,
) error {
	valid := src.Valid()
	if offsets, data, ok := src.StringParts(); ok {
		return w.encodeFlatStrings(cw, offsets, data, valid, offset, n, indices)
	}

	buf := w.valBuf[:n]
	// Fallback when string data wrapped past 4 GiB.
	for i := range n {
		row := offset + i
		if indices != nil {
			row = int(indices[i])
		}
		if valid != nil && !valid.Get(row) {
			buf[i] = pq.Value{}
		} else {
			buf[i] = pq.ByteArrayValue(src.Bytes(row))
			buf[i].SetDefinitionLevel(defValue)
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

// encodeFlatStrings reads the same row boundaries for exec and flat vec columns.
// ColumnWriter already identifies the column, so only the definition level is needed.
func (w *ShardWriter) encodeFlatStrings(
	cw *pq.ColumnWriter, offsets []uint32, data []byte, valid vec.Bitmap,
	offset, n int, indices []uint32,
) error {
	buf := w.valBuf[:n]
	if indices == nil {
		// A sliced result can start partway through the byte arena.
		start := offsets[offset]
		ends := offsets[offset+1 : offset+n+1]
		if valid == nil {
			for i, end := range ends {
				buf[i] = pq.ByteArrayValue(data[start:end])
				buf[i].SetDefinitionLevel(defValue)
				start = end
			}
		} else {
			for i, end := range ends {
				if valid.Get(offset + i) {
					buf[i] = pq.ByteArrayValue(data[start:end])
					buf[i].SetDefinitionLevel(defValue)
				} else {
					buf[i] = pq.Value{}
				}
				start = end
			}
		}
	} else {
		for i, index := range indices {
			row := int(index)
			if valid != nil && !valid.Get(row) {
				buf[i] = pq.Value{}
				continue
			}
			buf[i] = pq.ByteArrayValue(data[offsets[row]:offsets[row+1]])
			buf[i].SetDefinitionLevel(defValue)
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeInt64Fallback(cw *pq.ColumnWriter, src *exec.Column, offset, n int, indices []uint32, colIdx int) error {
	buf := w.valBuf[:n]
	nullVal := pq.Value{}.Level(0, defNull, colIdx)
	ints := src.Ints()
	floats := src.Floats()
	kinds := src.Kinds
	for i := range n {
		row := offset + i
		if indices != nil {
			row = int(indices[i])
		}
		k := src.Kind
		if k == exec.KindAny && row < len(kinds) {
			k = kinds[row]
		}
		switch k {
		case vec.KindInt:
			if src.Valid() == nil || src.Valid().Get(row) {
				buf[i] = pq.Int64Value(ints[row]).Level(0, defValue, colIdx)
			} else {
				buf[i] = nullVal
			}
		case vec.KindFloat:
			if src.Valid() == nil || src.Valid().Get(row) {
				buf[i] = pq.Int64Value(int64(floats[row])).Level(0, defValue, colIdx)
			} else {
				buf[i] = nullVal
			}
		case vec.KindString:
			if v, err := strconv.ParseInt(string(src.Bytes(row)), 10, 64); err == nil {
				buf[i] = pq.Int64Value(v).Level(0, defValue, colIdx)
			} else {
				buf[i] = nullVal
			}
		default:
			buf[i] = nullVal
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeTimestampFallback(cw *pq.ColumnWriter, src *exec.Column, offset, n int, indices []uint32, colIdx int) error {
	buf := w.valBuf[:n]
	nullVal := pq.Value{}.Level(0, defNull, colIdx)
	ints := src.Ints()
	kinds := src.Kinds
	valid := src.Valid()
	for i := range n {
		row := offset + i
		if indices != nil {
			row = int(indices[i])
		}
		if valid != nil && !valid.Get(row) {
			buf[i] = nullVal
			continue
		}
		k := src.Kind
		if k == exec.KindAny && row < len(kinds) {
			k = kinds[row]
		}
		switch k {
		case vec.KindInt:
			buf[i] = pq.Int64Value(ints[row]).Level(0, defValue, colIdx)
		case vec.KindString:
			if ts, err := time.Parse(time.RFC3339, string(src.Bytes(row))); err == nil {
				buf[i] = pq.Int64Value(ts.UnixNano()).Level(0, defValue, colIdx)
			} else {
				buf[i] = nullVal
			}
		default:
			buf[i] = nullVal
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeDoubleFallback(cw *pq.ColumnWriter, src *exec.Column, offset, n int, indices []uint32, colIdx int) error {
	buf := w.valBuf[:n]
	nullVal := pq.Value{}.Level(0, defNull, colIdx)
	ints := src.Ints()
	floats := src.Floats()
	kinds := src.Kinds
	valid := src.Valid()
	for i := range n {
		row := offset + i
		if indices != nil {
			row = int(indices[i])
		}
		if valid != nil && !valid.Get(row) {
			buf[i] = nullVal
			continue
		}
		k := src.Kind
		if k == exec.KindAny && row < len(kinds) {
			k = kinds[row]
		}
		switch k {
		case vec.KindFloat:
			buf[i] = pq.DoubleValue(floats[row]).Level(0, defValue, colIdx)
		case vec.KindInt:
			buf[i] = pq.DoubleValue(float64(ints[row])).Level(0, defValue, colIdx)
		case vec.KindString:
			if f, err := strconv.ParseFloat(string(src.Bytes(row)), 64); err == nil {
				buf[i] = pq.DoubleValue(f).Level(0, defValue, colIdx)
			} else {
				buf[i] = nullVal
			}
		default:
			buf[i] = nullVal
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeBoolFallback(cw *pq.ColumnWriter, src *exec.Column, offset, n int, indices []uint32, colIdx int) error {
	buf := w.valBuf[:n]
	trueVal := pq.BooleanValue(true).Level(0, defValue, colIdx)
	falseVal := pq.BooleanValue(false).Level(0, defValue, colIdx)
	nullVal := pq.Value{}.Level(0, defNull, colIdx)
	bools := src.Bools()
	kinds := src.Kinds
	valid := src.Valid()
	for i := range n {
		row := offset + i
		if indices != nil {
			row = int(indices[i])
		}
		if valid != nil && !valid.Get(row) {
			buf[i] = nullVal
			continue
		}
		k := src.Kind
		if k == exec.KindAny && row < len(kinds) {
			k = kinds[row]
		}
		if k == vec.KindBool {
			if bools.Get(row) {
				buf[i] = trueVal
			} else {
				buf[i] = falseVal
			}
		} else {
			buf[i] = nullVal
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

func (w *ShardWriter) encodeListExec(cw *pq.ColumnWriter, elemType ColumnType, src *exec.Column, offset, n int, indices []uint32, colIdx int) error {
	out := w.valBuf[:0]
	nullVal := pq.Value{}.Level(0, defNull, colIdx)
	emptyVal := pq.Value{}.Level(0, defValue, colIdx)
	valid := src.Valid()
	kinds := src.Kinds

	for i := range n {
		row := offset + i
		if indices != nil {
			row = int(indices[i])
		}
		if valid != nil && !valid.Get(row) {
			out = append(out, nullVal)
			continue
		}
		if src.Kind == exec.KindAny && (row >= len(kinds) || kinds[row] != vec.KindVariant) {
			out = append(out, nullVal)
			continue
		}
		raw := src.Bytes(row)
		body, ok := variant.ArrayBody(raw)
		if !ok {
			out = append(out, nullVal)
			continue
		}
		if len(body) == 0 {
			out = append(out, emptyVal)
			continue
		}
		for elemIdx := 0; len(body) > 0; elemIdx++ {
			rep := min(elemIdx, 1)
			k, bv, iv, fv, sv, rest := variant.DecodeNext(body)
			body = rest
			switch k {
			case variant.ElemNull:
				out = append(out, pq.Value{}.Level(rep, defListElemNull, colIdx))
			case variant.ElemBool:
				out = append(out, pq.BooleanValue(bv).Level(rep, defListElem, colIdx))
			case variant.ElemInt:
				if elemType == ColDouble {
					out = append(out, pq.DoubleValue(float64(iv)).Level(rep, defListElem, colIdx))
				} else {
					out = append(out, pq.Int64Value(iv).Level(rep, defListElem, colIdx))
				}
			case variant.ElemFloat:
				out = append(out, pq.DoubleValue(fv).Level(rep, defListElem, colIdx))
			case variant.ElemString:
				out = append(out, pq.ByteArrayValue(sv).Level(rep, defListElem, colIdx))
			default:
				out = append(out, pq.Value{}.Level(rep, defListElemNull, colIdx))
			}
		}
	}
	w.valBuf = out[:min(cap(out), encodeChunkRows)]
	_, err := cw.WriteRowValues(out)
	return err
}

// encodeTextExec encodes mixed-type, object, or variant columns as text/JSON
// into a reusable chunk byte arena so zero per-row []byte allocations occur.
func (w *ShardWriter) encodeTextExec(cw *pq.ColumnWriter, src *exec.Column, offset, n int, indices []uint32, colIdx int) error {
	if cap(w.spans) < n {
		w.spans = make([]textSpan, max(n, encodeChunkRows))
	}
	if w.textBuf == nil {
		w.textBuf = make([]byte, 0, 64<<10)
	}
	text := w.textBuf[:0]
	spans := w.spans[:n]
	ints := src.Ints()
	floats := src.Floats()
	bools := src.Bools()
	kinds := src.Kinds
	valid := src.Valid()

	const nullSpanLen = ^uint32(0)

	for i := range n {
		row := offset + i
		if indices != nil {
			row = int(indices[i])
		}
		if valid != nil && !valid.Get(row) {
			spans[i] = textSpan{len: nullSpanLen}
			continue
		}
		k := src.Kind
		if k == exec.KindAny {
			if row >= len(kinds) {
				spans[i] = textSpan{len: nullSpanLen}
				continue
			}
			k = kinds[row]
		}
		start := len(text)
		switch k {
		case exec.KindAny, vec.KindNull:
			spans[i] = textSpan{len: nullSpanLen}
			continue
		case vec.KindString:
			text = append(text, src.Bytes(row)...)
		case vec.KindInt:
			text = strconv.AppendInt(text, ints[row], 10)
		case vec.KindFloat:
			text = appendFloatText(text, floats[row])
		case vec.KindBool:
			text = strconv.AppendBool(text, bools.Get(row))
		case vec.KindVariant:
			var err error
			if text, err = variant.AppendJSON(text, src.Bytes(row)); err != nil {
				return err
			}
		default:
			spans[i] = textSpan{len: nullSpanLen}
			continue
		}
		spans[i] = textSpan{off: uint32(start), len: uint32(len(text) - start)}
	}
	w.textBuf = text

	buf := w.valBuf[:n]
	nullVal := pq.Value{}.Level(0, defNull, colIdx)
	for i := range n {
		sp := spans[i]
		if sp.len == nullSpanLen {
			buf[i] = nullVal
		} else {
			buf[i] = pq.ByteArrayValue(text[sp.off:sp.off+sp.len]).Level(0, defValue, colIdx)
		}
	}
	_, err := cw.WriteRowValues(buf)
	return err
}

// encodeVecColumnChunk encodes a raw vec.Column (Flat, Dict with Codes8/Codes16,
// or Const) directly into cw with zero string materialization for dictionary columns.
func (w *ShardWriter) encodeVecColumnChunk(cw *pq.ColumnWriter, spec *ColumnSpec, src *vec.Column, offset, n int) error {
	colIdx := spec.Index
	buf := w.valBuf[:n]
	nullVal := pq.Value{}.Level(0, defNull, colIdx)
	if src == nil || src.Kind == vec.KindNull {
		for i := range n {
			buf[i] = nullVal
		}
		_, err := cw.WriteRowValues(buf)
		return err
	}

	valid := src.Valid
	if src.Layout == vec.Const {
		var cv pq.Value
		switch spec.Type {
		case ColInt64, ColTimestamp:
			cv = pq.Int64Value(src.Ints[0]).Level(0, defValue, colIdx)
		case ColDouble:
			if src.Kind == vec.KindInt {
				cv = pq.DoubleValue(float64(src.Ints[0])).Level(0, defValue, colIdx)
			} else {
				cv = pq.DoubleValue(src.Floats[0]).Level(0, defValue, colIdx)
			}
		case ColBool:
			cv = pq.BooleanValue(src.Bools.Get(0)).Level(0, defValue, colIdx)
		default:
			cv = pq.ByteArrayValue(src.DictValue(0)).Level(0, defValue, colIdx)
		}
		if valid == nil {
			for i := range n {
				buf[i] = cv
			}
		} else {
			for i := range n {
				if valid.Get(offset + i) {
					buf[i] = cv
				} else {
					buf[i] = nullVal
				}
			}
		}
		_, err := cw.WriteRowValues(buf)
		return err
	}

	if src.Layout == vec.Dict && src.Kind == vec.KindString {
		// Pre-build a table of parquet.Value pointing zero-copy into src.Data
		// once per chunk, then map Codes8/Codes16 with a single array lookup.
		dlen := src.DictLen()
		if cap(w.dictValBuf) < dlen {
			w.dictValBuf = make([]pq.Value, dlen)
		}
		dvals := w.dictValBuf[:dlen]
		for code := range dlen {
			dvals[code] = pq.ByteArrayValue(src.DictValue(code)).Level(0, defValue, colIdx)
		}
		if len(src.Codes8) > 0 {
			codes := src.Codes8[offset : offset+n]
			if valid == nil {
				for i, c := range codes {
					buf[i] = dvals[c]
				}
			} else {
				for i, c := range codes {
					if valid.Get(offset + i) {
						buf[i] = dvals[c]
					} else {
						buf[i] = nullVal
					}
				}
			}
		} else {
			codes := src.Codes16[offset : offset+n]
			if valid == nil {
				for i, c := range codes {
					buf[i] = dvals[c]
				}
			} else {
				for i, c := range codes {
					if valid.Get(offset + i) {
						buf[i] = dvals[c]
					} else {
						buf[i] = nullVal
					}
				}
			}
		}
		_, err := cw.WriteRowValues(buf)
		return err
	}

	// Flat vec.Column fast paths.
	switch spec.Type {
	case ColInt64, ColTimestamp:
		return w.encodeInt64Fast(cw, src.Ints, valid, offset, n, nil)
	case ColDouble:
		if src.Kind == vec.KindInt {
			return w.encodeIntAsDoubleFast(cw, src.Ints, valid, offset, n, nil)
		}
		return w.encodeDoubleFast(cw, src.Floats, valid, offset, n, nil)
	case ColBool:
		return w.encodeBoolFast(cw, src.Bools, valid, offset, n, nil)
	case ColString:
		return w.encodeFlatStrings(cw, src.Offsets, src.Data, valid, offset, n, nil)
	default:
		if cap(w.spans) < n {
			w.spans = make([]textSpan, max(n, encodeChunkRows))
		}
		if w.textBuf == nil {
			w.textBuf = make([]byte, 0, 64<<10)
		}
		text := w.textBuf[:0]
		spans := w.spans[:n]
		const nullSpanLen = ^uint32(0)
		for i := range n {
			r := offset + i
			if valid != nil && !valid.Get(r) {
				spans[i] = textSpan{len: nullSpanLen}
				continue
			}
			start := len(text)
			switch src.Kind {
			case vec.KindVariant:
				var err error
				if text, err = variant.AppendJSON(text, src.Bytes(r)); err != nil {
					return err
				}
			case vec.KindString:
				text = append(text, src.Bytes(r)...)
			case vec.KindInt:
				text = strconv.AppendInt(text, src.Ints[r], 10)
			case vec.KindFloat:
				text = appendFloatText(text, src.Floats[r])
			case vec.KindBool:
				text = strconv.AppendBool(text, src.Bools.Get(r))
			}
			spans[i] = textSpan{off: uint32(start), len: uint32(len(text) - start)}
		}
		w.textBuf = text
		for i := range n {
			sp := spans[i]
			if sp.len == nullSpanLen {
				buf[i] = nullVal
			} else {
				buf[i] = pq.ByteArrayValue(text[sp.off:sp.off+sp.len]).Level(0, defValue, colIdx)
			}
		}
		_, err := cw.WriteRowValues(buf)
		return err
	}
}

func appendFloatText(dst []byte, f float64) []byte {
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	return strconv.AppendFloat(dst, f, format, -1, 64)
}

// appendPartitionValue formats a typed cell value into dst with Hive URL escaping.
func appendPartitionValue(dst []byte, col *exec.Column, row int, isTimestamp bool) []byte {
	if col == nil {
		return append(dst, hiveNullPartition...)
	}
	valid := col.Valid()
	if valid != nil && !valid.Get(row) {
		return append(dst, hiveNullPartition...)
	}
	k := col.Kind
	if k == exec.KindAny {
		if row >= len(col.Kinds) {
			return append(dst, hiveNullPartition...)
		}
		k = col.Kinds[row]
	}
	switch k {
	case exec.KindAny, vec.KindNull:
		return append(dst, hiveNullPartition...)
	case vec.KindString:
		raw := col.Bytes(row)
		if len(raw) == 0 {
			return append(dst, hiveNullPartition...)
		}
		return appendHiveEscaped(dst, raw)
	case vec.KindInt:
		if isTimestamp {
			var ts [64]byte
			return appendHiveEscaped(dst, timestamp.AppendRFC3339(ts[:0], col.Ints()[row]))
		}
		return strconv.AppendInt(dst, col.Ints()[row], 10)
	case vec.KindFloat:
		return appendFloatText(dst, col.Floats()[row])
	case vec.KindBool:
		return strconv.AppendBool(dst, col.Bools().Get(row))
	case vec.KindVariant:
		var tmp [128]byte
		out, err := variant.AppendJSON(tmp[:0], col.Bytes(row))
		if err != nil || len(out) == 0 {
			return append(dst, hiveNullPartition...)
		}
		return appendHiveEscaped(dst, out)
	default:
		return append(dst, hiveNullPartition...)
	}
}

const hiveNullPartition = "__HIVE_DEFAULT_PARTITION__"

const upperHex = "0123456789ABCDEF"

func appendHiveEscaped(dst, s []byte) []byte {
	for _, b := range s {
		if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') ||
			b == '-' || b == '_' || b == '.' || b == '~' {
			dst = append(dst, b)
		} else {
			dst = append(dst, '%', upperHex[b>>4], upperHex[b&0x0F])
		}
	}
	return dst
}
