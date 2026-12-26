package encode

import (
	"context"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	pq "github.com/lynxbase/lynxdb/pkg/export/parquet"
)

// Share the CLI exporter’s column writers, row group limits and pooled codec.
type parquetWriter struct{ w *pq.ShardWriter }

func (p *parquetWriter) open(cfg StreamEncoderConfig, s ResolvedSchema, b *exec.Result) error {
	w, err := pq.NewStreamWriter(cfg.Writer, s.Schema, b)
	p.w = w
	return err
}

func (p *parquetWriter) batch(ctx context.Context, b *exec.Result) error {
	return p.w.WriteBatch(ctx, b)
}

func (p *parquetWriter) close() error {
	ctx := context.Background()
	if p.w.TotalRows() == 0 {
		if err := p.w.WriteEmptyFile(ctx); err != nil {
			return err
		}
	}
	_, err := p.w.Close(ctx)
	return err
}

func (p *parquetWriter) release() {
	if p.w != nil {
		_ = p.w.Abort(context.Background())
	}
}
