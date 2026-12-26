package encode

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// BatchEncoder is the shared lifecycle of query exports. Release is required
// even when execution fails before the terminal metadata frame.
type BatchEncoder interface {
	WriteBatch(context.Context, *exec.Result, ir.Schema) error
	WriteFinalLine([]byte, func()) error
	Flush() error
	Rows() int64
	WriteErr() error
	Release()
}

type Format struct {
	ContentType             string
	SupportsHTTPCompression bool
	New                     func(StreamEncoderConfig) BatchEncoder
}

// Registry associates wire formats with per-request encoder factories.
type Registry map[string]Format

func NewRegistry() Registry {
	return Registry{
		"ndjson": {"application/x-ndjson", true, func(c StreamEncoderConfig) BatchEncoder { return NewStreamEncoder(c) }},
		"json": {"application/json", true, func(c StreamEncoderConfig) BatchEncoder {
			e := NewStreamEncoder(c)
			e.array = true
			e.buf.B = append(e.buf.B, '[')
			return e
		}},
		"csv":     {"text/csv; charset=utf-8", true, tableFactory(func() tableWriter { return &delimited{write: WriteCSV} })},
		"tsv":     {"text/tab-separated-values; charset=utf-8", true, tableFactory(func() tableWriter { return &delimited{write: WriteTSV} })},
		"arrow":   {"application/vnd.apache.arrow.stream", true, tableFactory(func() tableWriter { return arrowPool.Get().(*arrowWriter) })},
		"parquet": {"application/vnd.apache.parquet", false, tableFactory(func() tableWriter { return &parquetWriter{} })},
	}
}

// SchemaResolver combines the visible plan, prepared scan metadata and the
// first batch (for expressions or materialized results) before any output.
type SchemaResolver struct {
	Plan   ir.Schema
	Kinds  exec.StreamSchema
	Hidden func(string) bool
}

type ResolvedSchema struct {
	ir.Schema
	Names []string
}

func (s SchemaResolver) Resolve(batch *exec.Result) ResolvedSchema {
	kinds := make(map[string]uint8, len(s.Kinds))
	for name, mask := range s.Kinds {
		kinds[name] = mask
	}
	if batch != nil {
		for i := range batch.Columns {
			c := &batch.Columns[i]
			mask := kinds[c.Name]
			if mask == 0 {
				mask = 1 << c.Kind
				if c.Kind == exec.KindAny {
					mask = 0
					for _, k := range c.Kinds {
						if k != exec.KindAny {
							mask |= 1 << k
						}
					}
				}
			}
			kinds[c.Name] = mask
		}
	}
	var names []string
	if s.Plan.Open {
		names = make([]string, 0, len(kinds))
		for name := range kinds {
			names = append(names, name)
		}
		slices.SortFunc(names, func(a, b string) int {
			if a != b {
				if a == ir.TimeColumn {
					return -1
				}
				if b == ir.TimeColumn {
					return 1
				}
			}
			return strings.Compare(a, b)
		})
	} else {
		names = s.Plan.Names()
	}
	if s.Hidden != nil {
		names = slices.DeleteFunc(names, s.Hidden)
	}
	cols := make([]ir.Column, len(names))
	for i, name := range names {
		col, _ := s.Plan.Lookup(name)
		col.Name = name
		col.Nullable = true
		mask := kinds[name] &^ (1 << vec.KindNull)
		switch {
		case name == ir.TimeColumn:
			col.Type = ir.Timestamp
		case mask&(mask-1) != 0 || mask == 1<<vec.KindVariant:
			col.Type = ir.Object
		case col.Type.Kind == ir.KindAny || col.Type.Kind == ir.KindNull:
			switch mask {
			case 1 << vec.KindInt:
				col.Type = ir.Int
			case 1 << vec.KindFloat:
				col.Type = ir.Float
			case 1 << vec.KindBool:
				col.Type = ir.Bool
			case 1 << vec.KindString:
				col.Type = ir.String
			default:
				col.Type = ir.Object
			}
		}
		cols[i] = col
	}
	return ResolvedSchema{ir.ClosedSchema(cols...), names}
}

type tableWriter interface {
	open(StreamEncoderConfig, ResolvedSchema, *exec.Result) error
	batch(context.Context, *exec.Result) error
	close() error
	release()
}

type tableEncoder struct {
	cfg      StreamEncoderConfig
	out      tableWriter
	started  bool
	fallback map[string]struct{}
	rows     int64
	err      error
	writeErr error
}

func tableFactory(newWriter func() tableWriter) func(StreamEncoderConfig) BatchEncoder {
	return func(cfg StreamEncoderConfig) BatchEncoder {
		if cfg.Resolver == nil {
			cfg.Resolver = &SchemaResolver{Plan: ir.OpenSchema()}
		}
		return &tableEncoder{cfg: cfg, out: newWriter()}
	}
}

func (e *tableEncoder) start(batch *exec.Result, plan ir.Schema) error {
	if e.started {
		return e.err
	}
	e.started = true
	if e.cfg.OnFirstWrite != nil {
		e.cfg.OnFirstWrite()
	}
	resolver := *e.cfg.Resolver
	resolver.Plan = plan
	resolved := resolver.Resolve(batch)
	// Row pipelines and external readers may have no footer. A new column
	// after the header must fail the export instead of silently losing data.
	if plan.Open && resolver.Kinds == nil && batch != nil {
		e.fallback = make(map[string]struct{}, len(resolved.Names))
		for _, name := range resolved.Names {
			e.fallback[name] = struct{}{}
		}
	}
	cfg := e.cfg
	cfg.Writer = e
	e.err = e.out.open(cfg, resolved, batch)
	return e.err
}

func (e *tableEncoder) Rows() int64 { return e.rows }

func (e *tableEncoder) WriteErr() error { return e.writeErr }

// Keep client disconnects distinct from export errors in query metrics.
func (e *tableEncoder) Write(p []byte) (int, error) {
	n, err := e.cfg.Writer.Write(p)
	if err != nil {
		e.writeErr = err
	}
	return n, err
}

func (e *tableEncoder) Release() {
	if e.out != nil {
		e.out.release()
		e.out = nil
	}
}

func (e *tableEncoder) Flush() error {
	if e.err == nil && e.started && e.cfg.Flush != nil {
		e.err = e.cfg.Flush()
		e.writeErr = e.err
	}
	return e.err
}

func (e *tableEncoder) WriteBatch(ctx context.Context, b *exec.Result, schema ir.Schema) error {
	if e.fallback != nil {
		for i := range b.Columns {
			name := b.Columns[i].Name
			if _, ok := e.fallback[name]; !ok && (e.cfg.Resolver.Hidden == nil || !e.cfg.Resolver.Hidden(name)) {
				e.err = errors.New("export schema changed after first batch, select explicit fields")
				return e.err
			}
		}
	}
	if err := e.start(b, schema); err != nil {
		return err
	}
	if err := e.out.batch(ctx, b); err != nil {
		e.err = err
		return err
	}
	e.rows += int64(b.Rows)
	return nil
}

func (e *tableEncoder) WriteFinalLine(_ []byte, done func()) error {
	if err := e.start(nil, e.cfg.Resolver.Plan); err != nil {
		return err
	}
	e.err = e.out.close()
	if e.err == nil && done != nil {
		done()
	}
	return e.err
}

type delimited struct {
	write func(context.Context, io.Writer, *exec.Result, []map[string]event.Value, StreamOptions) error
	w     io.Writer
	opts  StreamOptions
}

func (d *delimited) open(cfg StreamEncoderConfig, s ResolvedSchema, _ *exec.Result) error {
	d.w = cfg.Writer
	d.opts = StreamOptions{Columns: s.Names, Schema: s.Schema, WithNames: true, Locked: true}
	return nil
}

func (d *delimited) batch(ctx context.Context, b *exec.Result) error {
	err := d.write(ctx, d.w, b, nil, d.opts)
	d.opts.WithNames = false
	return err
}

func (d *delimited) close() error {
	if d.opts.WithNames {
		return d.batch(context.Background(), &exec.Result{})
	}
	return nil
}

func (*delimited) release() {}
