package parquet

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/export"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

// Options configures a streaming columnar Parquet Exporter.
type Options struct {
	Destination          string
	Compression          string   // zstd (default), snappy, uncompressed
	PartitionBy          []string // optional Hive partition columns
	MaxFileSize          int64    // default 256 MiB
	RowGroupRows         int64    // default 128K
	PageBufferSize       int      // default 256 KiB
	BloomColumns         []string // optional XXH64 split-block Bloom filter columns
	MaxOpenWriters       int      // default 32 (Hive partition LRU cap)
	WriteSuccessManifest bool     // emit _SUCCESS JSON manifest after all shards commit
	SingleFile           bool     // force single output file (e.g. -o out.parquet)
	DisableDictionary    bool     // disable RLE dictionary encoding on string columns
}

// Exporter orchestrates parallel zero-boxed columnar Parquet export over an
// export.Sink (local disk, S3 Multipart Upload, or enterprise custom Sink).
type Exporter struct {
	sink export.Sink
	opts Options
	cfg  ShardConfig

	schemaMu sync.Mutex
	schema   *LockedSchema
	pool     *PartitionPool

	workersMu sync.Mutex
	workers   map[int]*workerShard

	// singleMu serializes writes when SingleFile is true.
	singleMu     sync.Mutex
	singleWriter *ShardWriter

	aborted bool
}

type workerShard struct {
	mu     sync.Mutex
	writer *ShardWriter
}

// NewExporter creates a streaming Parquet Exporter targeting sink.
func NewExporter(sink export.Sink, opts Options) (*Exporter, error) {
	if sink == nil {
		return nil, fmt.Errorf("%w: exporter requires non-nil sink", export.ErrInvalidSpec)
	}
	comp, err := export.NormalizeCompression(opts.Compression)
	if err != nil {
		return nil, err
	}
	opts.Compression = comp
	if opts.MaxFileSize < 0 {
		return nil, fmt.Errorf("%w: max_file_size must be non-negative", export.ErrInvalidSpec)
	}
	if opts.MaxFileSize == 0 && !opts.SingleFile {
		opts.MaxFileSize = export.DefaultMaxFileSize
	}
	if opts.RowGroupRows <= 0 {
		opts.RowGroupRows = export.DefaultRowGroupRows
	}
	if opts.PageBufferSize <= 0 {
		opts.PageBufferSize = export.DefaultPageBufferSize
	}
	if opts.MaxOpenWriters <= 0 {
		opts.MaxOpenWriters = export.DefaultMaxOpenWriters
	}
	if opts.SingleFile && len(opts.PartitionBy) > 0 {
		return nil, fmt.Errorf("%w: partition_by requires a directory or S3 prefix destination, not a single file", export.ErrInvalidSpec)
	}

	cfg := ShardConfig{
		Compression:    opts.Compression,
		MaxFileSize:    opts.MaxFileSize,
		RowGroupRows:   opts.RowGroupRows,
		PageBufferSize: opts.PageBufferSize,
		BloomColumns:   opts.BloomColumns,
		SingleFile:     opts.SingleFile,
		UseDictionary:  !opts.DisableDictionary,
	}

	return &Exporter{
		sink:    sink,
		opts:    opts,
		cfg:     cfg,
		workers: make(map[int]*workerShard),
	}, nil
}

// LockInitialSchema locks the Parquet schema before row 0 when irSchema is closed.
func (e *Exporter) LockInitialSchema(irSchema ir.Schema) {
	if !CanLockBeforeRows(irSchema) {
		return
	}
	e.schemaMu.Lock()
	defer e.schemaMu.Unlock()
	if e.schema == nil {
		e.schema = LockSchema(irSchema, nil, e.cfg.UseDictionary)
	}
}

// MaxOpenPartitionWriters returns the peak concurrent open Hive partition
// writers (0 when unpartitioned).
func (e *Exporter) MaxOpenPartitionWriters() int {
	e.schemaMu.Lock()
	p := e.pool
	e.schemaMu.Unlock()
	if p == nil {
		return 0
	}
	return p.MaxConcurrentOpen()
}

// ConsumeBatch handles one columnar *exec.Result batch from worker workerID.
// Safe for concurrent calls across distinct workerIDs (e.g. columnar.StreamParallel).
func (e *Exporter) ConsumeBatch(ctx context.Context, workerID int, batch *exec.Result, irSchema ir.Schema) error {
	if batch == nil || batch.Rows == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	schema, pool, err := e.ensureSchemaAndPool(irSchema, batch)
	if err != nil {
		return err
	}

	if pool != nil {
		return pool.WriteBatch(ctx, batch)
	}

	if e.opts.SingleFile {
		e.singleMu.Lock()
		defer e.singleMu.Unlock()
		if e.aborted {
			return context.Canceled
		}
		if e.singleWriter == nil {
			sw, err := NewShardWriter(e.sink, schema, e.cfg, func(int) string {
				return "part-00000-0000.parquet"
			})
			if err != nil {
				return err
			}
			e.singleWriter = sw
		}
		return e.singleWriter.WriteBatch(ctx, batch)
	}

	ws, err := e.getOrCreateWorker(workerID, schema)
	if err != nil {
		return err
	}
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return ws.writer.WriteBatch(ctx, batch)
}

func (e *Exporter) ensureSchemaAndPool(irSchema ir.Schema, firstBatch *exec.Result) (*LockedSchema, *PartitionPool, error) {
	e.schemaMu.Lock()
	defer e.schemaMu.Unlock()
	if e.aborted {
		return nil, nil, context.Canceled
	}
	if e.schema == nil {
		e.schema = LockSchema(irSchema, firstBatch, e.cfg.UseDictionary)
	}
	if len(e.opts.PartitionBy) > 0 && e.pool == nil {
		e.pool = NewPartitionPool(e.sink, e.schema, e.cfg, e.opts.PartitionBy, e.opts.MaxOpenWriters)
	}
	return e.schema, e.pool, nil
}

func (e *Exporter) getOrCreateWorker(workerID int, schema *LockedSchema) (*workerShard, error) {
	e.workersMu.Lock()
	defer e.workersMu.Unlock()
	if e.aborted {
		return nil, context.Canceled
	}
	if ws, ok := e.workers[workerID]; ok {
		return ws, nil
	}
	wid := workerID
	sw, err := NewShardWriter(e.sink, schema, e.cfg, func(seq int) string {
		return fmt.Sprintf("part-%05d-%04d.parquet", wid, seq)
	})
	if err != nil {
		return nil, err
	}
	ws := &workerShard{writer: sw}
	e.workers[workerID] = ws
	return ws, nil
}

// Finish flushes and commits all open shards, emits an empty valid Parquet file
// if 0 rows were consumed, and writes the _SUCCESS manifest only after every
// shard commits cleanly.
func (e *Exporter) Finish(ctx context.Context, fallbackSchema ir.Schema) (export.Result, error) {
	var (
		allParts     []export.CommittedPart
		stringFields []string
	)
	addStringFields := func(fs []string) {
		for _, f := range fs {
			if !slices.Contains(stringFields, f) {
				stringFields = append(stringFields, f)
			}
		}
	}

	e.schemaMu.Lock()
	schema := e.schema
	pool := e.pool
	e.schemaMu.Unlock()

	if pool != nil {
		parts, err := pool.Close(ctx)
		if err != nil {
			_ = e.Abort(ctx)
			return export.Result{}, err
		}
		allParts = append(allParts, parts...)
		if schema != nil {
			addStringFields(schema.StringFields)
		}
	} else if e.opts.SingleFile {
		e.singleMu.Lock()
		sw := e.singleWriter
		e.singleWriter = nil
		e.singleMu.Unlock()
		if sw != nil {
			parts, err := sw.Close(ctx)
			if err != nil {
				_ = sw.Abort(ctx)
				return export.Result{}, err
			}
			allParts = append(allParts, parts...)
			addStringFields(sw.Schema().StringFields)
		}
	} else {
		e.workersMu.Lock()
		list := make([]*workerShard, 0, len(e.workers))
		for _, ws := range e.workers {
			list = append(list, ws)
		}
		clear(e.workers)
		e.workersMu.Unlock()

		// Commit worker shards concurrently so multi-shard CompleteMultipartUpload
		// calls overlap across S3 connections.
		type shardRes struct {
			parts  []export.CommittedPart
			fields []string
			err    error
		}
		results := make([]shardRes, len(list))
		var wg sync.WaitGroup
		wg.Add(len(list))
		for i, ws := range list {
			go func(idx int, w *workerShard) {
				defer wg.Done()
				w.mu.Lock()
				defer w.mu.Unlock()
				parts, err := w.writer.Close(ctx)
				results[idx] = shardRes{
					parts:  parts,
					fields: w.writer.Schema().StringFields,
					err:    err,
				}
			}(i, ws)
		}
		wg.Wait()

		var firstErr error
		for _, r := range results {
			if r.err != nil && firstErr == nil {
				firstErr = r.err
			}
			allParts = append(allParts, r.parts...)
			addStringFields(r.fields)
		}
		if firstErr != nil {
			_ = e.Abort(ctx)
			return export.Result{}, firstErr
		}
	}

	// 0-row export: emit a single valid empty Parquet file with the locked
	// schema (or optional _time column) so downstream readers succeed.
	if len(allParts) == 0 && len(e.opts.PartitionBy) == 0 {
		if schema == nil {
			schema = LockSchema(fallbackSchema, nil, e.cfg.UseDictionary)
		}
		sw, err := NewShardWriter(e.sink, schema, e.cfg, func(int) string {
			return "part-00000-0000.parquet"
		})
		if err != nil {
			return export.Result{}, err
		}
		if err := sw.WriteEmptyFile(ctx); err != nil {
			_ = sw.Abort(ctx)
			return export.Result{}, err
		}
		allParts = append(allParts, sw.CommittedParts()...)
		addStringFields(schema.StringFields)
	}

	slices.SortFunc(allParts, func(a, b export.CommittedPart) int {
		return strings.Compare(a.Path, b.Path)
	})

	var totalRows, totalBytes int64
	for _, p := range allParts {
		totalRows += p.Rows
		totalBytes += p.Bytes
	}

	res := export.Result{
		Destination:  e.opts.Destination,
		Format:       export.FormatParquet,
		Compression:  e.opts.Compression,
		Rows:         totalRows,
		Bytes:        totalBytes,
		Parts:        allParts,
		StringFields: stringFields,
	}

	if e.opts.WriteSuccessManifest && !e.opts.SingleFile {
		manifest := export.SuccessManifest{
			Format:      export.FormatParquet,
			Compression: e.opts.Compression,
			Rows:        totalRows,
			Bytes:       totalBytes,
			Parts:       allParts,
			CompletedAt: time.Now().UTC(),
		}
		payload, err := json.MarshalIndent(manifest, "", "  ")
		if err != nil {
			return export.Result{}, fmt.Errorf("marshal _SUCCESS manifest: %w", err)
		}
		if err := e.sink.WriteManifest(ctx, "_SUCCESS", payload); err != nil {
			return export.Result{}, fmt.Errorf("write _SUCCESS manifest: %w", err)
		}
		res.ManifestPath = "_SUCCESS"
	}

	return res, nil
}

// Abort cancels and cleans up every uncommitted shard and never writes _SUCCESS.
func (e *Exporter) Abort(ctx context.Context) error {
	e.schemaMu.Lock()
	e.aborted = true
	pool := e.pool
	e.schemaMu.Unlock()

	var firstErr error
	if pool != nil {
		if err := pool.Abort(ctx); err != nil {
			firstErr = err
		}
	}

	e.singleMu.Lock()
	sw := e.singleWriter
	e.singleWriter = nil
	e.singleMu.Unlock()
	if sw != nil {
		if err := sw.Abort(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	e.workersMu.Lock()
	list := make([]*workerShard, 0, len(e.workers))
	for _, ws := range e.workers {
		list = append(list, ws)
	}
	clear(e.workers)
	e.workersMu.Unlock()

	for _, ws := range list {
		ws.mu.Lock()
		err := ws.writer.Abort(ctx)
		ws.mu.Unlock()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if s3Sink, ok := e.sink.(*export.S3MultipartSink); ok {
		if err := s3Sink.AbortAll(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
