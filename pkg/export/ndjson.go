package export

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// NDJSONOptions configures a streaming columnar NDJSON exporter over a Sink.
type NDJSONOptions struct {
	Destination          string
	Compression          string // uncompressed (default) or zstd
	MaxFileSize          int64  // default 256 MiB
	WriteSuccessManifest bool
	SingleFile           bool
}

// NDJSONExporter writes typed *exec.Result batches directly to NDJSON shards
// without allocating per-row Go maps.
type NDJSONExporter struct {
	sink Sink
	opts NDJSONOptions

	mu           sync.Mutex
	workers      map[int]*ndjsonWorker
	singleWriter *ndjsonWorker
	aborted      bool
}

type ndjsonWorker struct {
	mu        sync.Mutex
	sink      Sink
	opts      NDJSONOptions
	pathFor   func(seq int) string
	seq       int
	part      PartWriter
	zw        *zstd.Encoder
	w         io.Writer
	written   int64
	shardRows int64
	buf       []byte
	committed []CommittedPart
}

// NewNDJSONExporter creates a streaming columnar NDJSON exporter targeting sink.
func NewNDJSONExporter(sink Sink, opts NDJSONOptions) (*NDJSONExporter, error) {
	if sink == nil {
		return nil, fmt.Errorf("%w: ndjson exporter requires non-nil sink", ErrInvalidSpec)
	}
	comp := strings.ToLower(strings.TrimSpace(opts.Compression))
	switch comp {
	case "", CompressionUncompressed, "none":
		comp = CompressionUncompressed
	case CompressionZstd:
		comp = CompressionZstd
	default:
		return nil, fmt.Errorf("%w: ndjson export supports uncompressed or zstd compression, got %q", ErrInvalidSpec, opts.Compression)
	}
	opts.Compression = comp
	if opts.MaxFileSize == 0 && !opts.SingleFile {
		opts.MaxFileSize = DefaultMaxFileSize
	}
	return &NDJSONExporter{
		sink:    sink,
		opts:    opts,
		workers: make(map[int]*ndjsonWorker),
	}, nil
}

// ConsumeBatch encodes batch as NDJSON lines directly from typed columns.
func (e *NDJSONExporter) ConsumeBatch(ctx context.Context, workerID int, batch *exec.Result, schema ir.Schema) error {
	if batch == nil || batch.Rows == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	nw, err := e.workerFor(workerID)
	if err != nil {
		return err
	}
	nw.mu.Lock()
	defer nw.mu.Unlock()
	return nw.writeBatch(ctx, batch, schema)
}

func (e *NDJSONExporter) workerFor(workerID int) (*ndjsonWorker, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.aborted {
		return nil, context.Canceled
	}
	ext := ".ndjson"
	if e.opts.Compression == CompressionZstd {
		ext = ".ndjson.zst"
	}
	if e.opts.SingleFile {
		if e.singleWriter == nil {
			e.singleWriter = &ndjsonWorker{
				sink:    e.sink,
				opts:    e.opts,
				pathFor: func(int) string { return "part-00000-0000" + ext },
				buf:     make([]byte, 0, 64<<10),
			}
		}
		return e.singleWriter, nil
	}
	if w, ok := e.workers[workerID]; ok {
		return w, nil
	}
	wid := workerID
	w := &ndjsonWorker{
		sink:    e.sink,
		opts:    e.opts,
		pathFor: func(seq int) string { return fmt.Sprintf("part-%05d-%04d%s", wid, seq, ext) },
		buf:     make([]byte, 0, 64<<10),
	}
	e.workers[workerID] = w
	return w, nil
}

func (nw *ndjsonWorker) ensureOpen(ctx context.Context) error {
	if nw.part != nil {
		return nil
	}
	part, err := nw.sink.OpenPart(ctx, nw.pathFor(nw.seq))
	if err != nil {
		return err
	}
	nw.part = part
	nw.written = 0
	nw.shardRows = 0
	if nw.opts.Compression == CompressionZstd {
		zw, err := zstd.NewWriter(part, zstd.WithEncoderConcurrency(1))
		if err != nil {
			_ = part.Abort(ctx)
			nw.part = nil
			return err
		}
		nw.zw = zw
		nw.w = zw
	} else {
		nw.w = part
	}
	return nil
}

func (nw *ndjsonWorker) writeBatch(ctx context.Context, batch *exec.Result, schema ir.Schema) error {
	if err := nw.ensureOpen(ctx); err != nil {
		return err
	}
	isTS := make([]bool, len(batch.Columns))
	for c := range batch.Columns {
		name := batch.Columns[c].Name
		if name == ir.TimeColumn {
			isTS[c] = true
		} else if sc, ok := schema.Lookup(name); ok && sc.Type.Kind == ir.KindTimestamp {
			isTS[c] = true
		}
	}

	buf := nw.buf[:0]
	for row := range batch.Rows {
		buf = append(buf, '{')
		first := true
		for c := range batch.Columns {
			col := &batch.Columns[c]
			v := batch.Value(row, c)
			if col.Field && v.Kind == exec.KindAny {
				continue
			}
			if !first {
				buf = append(buf, ',')
			}
			first = false
			buf = variant.AppendJSONString(buf, []byte(col.Name))
			buf = append(buf, ':')
			switch v.Kind {
			case exec.KindAny, vec.KindNull:
				buf = append(buf, "null"...)
			case vec.KindBool:
				buf = strconv.AppendBool(buf, v.Bool)
			case vec.KindInt:
				if isTS[c] {
					buf = append(buf, '"')
					buf = timestamp.AppendRFC3339(buf, v.Int)
					buf = append(buf, '"')
				} else {
					buf = strconv.AppendInt(buf, v.Int, 10)
				}
			case vec.KindFloat:
				buf = variant.AppendJSONFloat(buf, v.Float)
			case vec.KindString:
				buf = variant.AppendJSONString(buf, v.Bytes)
			case vec.KindVariant:
				var err error
				if buf, err = variant.AppendJSON(buf, v.Bytes); err != nil {
					return err
				}
			default:
				buf = append(buf, "null"...)
			}
		}
		buf = append(buf, '}', '\n')
		if len(buf) >= 64<<10 {
			n, err := nw.w.Write(buf)
			nw.written += int64(n)
			if err != nil {
				return err
			}
			buf = buf[:0]
		}
	}
	if len(buf) > 0 {
		n, err := nw.w.Write(buf)
		nw.written += int64(n)
		if err != nil {
			return err
		}
		buf = buf[:0]
	}
	nw.buf = buf
	nw.shardRows += int64(batch.Rows)

	if !nw.opts.SingleFile && nw.opts.MaxFileSize > 0 && nw.written >= nw.opts.MaxFileSize {
		return nw.roll(ctx)
	}
	return nil
}

func (nw *ndjsonWorker) roll(ctx context.Context) error {
	if nw.part == nil {
		return nil
	}
	if nw.zw != nil {
		if err := nw.zw.Close(); err != nil {
			_ = nw.part.Abort(ctx)
			nw.zw = nil
			nw.w = nil
			nw.part = nil
			return err
		}
		nw.zw = nil
	}
	cp, err := nw.part.Commit(ctx)
	nw.w = nil
	nw.part = nil
	if err != nil {
		return err
	}
	cp.Rows = nw.shardRows
	nw.committed = append(nw.committed, cp)
	nw.seq++
	nw.written = 0
	nw.shardRows = 0
	return nil
}

func (nw *ndjsonWorker) abort(ctx context.Context) error {
	if nw.zw != nil {
		_ = nw.zw.Close()
		nw.zw = nil
	}
	nw.w = nil
	if nw.part != nil {
		p := nw.part
		nw.part = nil
		return p.Abort(ctx)
	}
	return nil
}

// Finish commits all open NDJSON shards and writes _SUCCESS if enabled.
func (e *NDJSONExporter) Finish(ctx context.Context) (Result, error) {
	e.mu.Lock()
	var list []*ndjsonWorker
	if e.singleWriter != nil {
		list = append(list, e.singleWriter)
		e.singleWriter = nil
	}
	for _, w := range e.workers {
		list = append(list, w)
	}
	clear(e.workers)
	e.mu.Unlock()

	var parts []CommittedPart
	for _, w := range list {
		w.mu.Lock()
		err := w.roll(ctx)
		wParts := w.committed
		w.mu.Unlock()
		if err != nil {
			_ = e.Abort(ctx)
			return Result{}, err
		}
		parts = append(parts, wParts...)
	}

	slices.SortFunc(parts, func(a, b CommittedPart) int {
		return strings.Compare(a.Path, b.Path)
	})
	var totalRows, totalBytes int64
	for _, p := range parts {
		totalRows += p.Rows
		totalBytes += p.Bytes
	}

	res := Result{
		Destination: e.opts.Destination,
		Format:      FormatNDJSON,
		Compression: e.opts.Compression,
		Rows:        totalRows,
		Bytes:       totalBytes,
		Parts:       parts,
	}
	if e.opts.WriteSuccessManifest && !e.opts.SingleFile {
		manifest := SuccessManifest{
			Format:      FormatNDJSON,
			Compression: e.opts.Compression,
			Rows:        totalRows,
			Bytes:       totalBytes,
			Parts:       parts,
			CompletedAt: time.Now().UTC(),
		}
		payload, err := json.MarshalIndent(manifest, "", "  ")
		if err != nil {
			return Result{}, err
		}
		if err := e.sink.WriteManifest(ctx, "_SUCCESS", payload); err != nil {
			return Result{}, err
		}
		res.ManifestPath = "_SUCCESS"
	}
	return res, nil
}

// Abort aborts every open NDJSON shard and never writes _SUCCESS.
func (e *NDJSONExporter) Abort(ctx context.Context) error {
	e.mu.Lock()
	e.aborted = true
	var list []*ndjsonWorker
	if e.singleWriter != nil {
		list = append(list, e.singleWriter)
		e.singleWriter = nil
	}
	for _, w := range e.workers {
		list = append(list, w)
	}
	clear(e.workers)
	e.mu.Unlock()

	var firstErr error
	for _, w := range list {
		w.mu.Lock()
		err := w.abort(ctx)
		w.mu.Unlock()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s3Sink, ok := e.sink.(*S3MultipartSink); ok {
		if err := s3Sink.AbortAll(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
