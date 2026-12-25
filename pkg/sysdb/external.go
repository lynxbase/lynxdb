package sysdb

import (
	"context"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// providerExternalSource adapts a VirtualProvider (or ringBuffer) to
// exec.ExternalSource so system.* tables execute directly inside LynxDB's
// vectorized columnar engine (exec.RunExternal and exec.EachExternal).
type providerExternalSource struct {
	spec        TableSpec
	provider    VirtualProvider
	schemaPaths []string
	secretCols  map[string]bool
	scan        *ir.Scan
}

var _ exec.ExternalSource = (*providerExternalSource)(nil)

func newProviderExternalSource(spec TableSpec, provider VirtualProvider, scan *ir.Scan) *providerExternalSource {
	paths := make([]string, len(spec.Columns))
	var secrets map[string]bool
	for i, c := range spec.Columns {
		paths[i] = c.Name
		if c.Secret {
			if secrets == nil {
				secrets = make(map[string]bool)
			}
			secrets[c.Name] = true
		}
	}

	return &providerExternalSource{
		spec:        spec,
		provider:    provider,
		schemaPaths: paths,
		secretCols:  secrets,
		scan:        scan,
	}
}

func (s *providerExternalSource) SchemaPaths() []string {
	return s.schemaPaths
}

func (s *providerExternalSource) Scan(ctx context.Context, req exec.ExternalScanReq, fn func(workerID int, batch *exec.ExternalBatch) error) error {
	if s.provider == nil {
		return nil
	}
	budget := req.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	var keyInfo auth.KeyInfo
	if k := auth.KeyInfoFromContext(ctx); k != nil {
		keyInfo = *k
	}

	cols := req.Paths
	if s.scan != nil && len(cols) == 0 && len(s.scan.Columns) > 0 {
		cols = s.scan.Columns
	}
	// Strip synthetic _time projection injected by opt.pruneNode on timeless tables.
	if len(cols) > 0 && !slices.Contains(s.schemaPaths, ir.TimeColumn) {
		filtered := make([]string, 0, len(cols))
		for _, c := range cols {
			if c != ir.TimeColumn {
				filtered = append(filtered, c)
			}
		}
		cols = filtered
	}

	var prune []ir.Expr
	var tr *ir.TimeRange
	if s.scan != nil {
		prune = s.scan.Prune
		tr = s.scan.Time
	}

	scanReq := ScanRequest{
		Columns:   cols,
		Prune:     prune,
		TimeRange: tr,
		Scope:     keyInfo,
		Budget:    budget,
	}

	var extBatch exec.ExternalBatch
	extBatch.Cols = make([]vec.Column, len(req.Paths))
	var emitted int64

	return s.provider.Scan(ctx, scanReq, func(vb *vec.Batch) error {
		if vb == nil || vb.Rows <= 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rows := vb.Rows
		if req.Limit > 0 && len(prune) == 0 && req.Filter == nil && emitted >= req.Limit {
			return nil
		}

		extBatch.Rows = rows
		extBatch.Times = nil
		extBatch.ClearSelection()

		// Populate _time slice if present on vb.
		if tIdx := vb.ColIndex(ir.TimeColumn); tIdx >= 0 && tIdx < len(vb.Cols) {
			tc := &vb.Cols[tIdx]
			if tc.Kind == vec.KindInt && tc.Valid == nil && len(tc.Ints) >= rows {
				extBatch.Times = tc.Ints[:rows]
			}
		}

		for i, path := range req.Paths {
			extBatch.Cols[i] = vec.Column{}
			srcIdx := vb.ColIndex(path)
			if srcIdx < 0 || srcIdx >= len(vb.Cols) {
				continue
			}
			srcCol := vb.Cols[srcIdx]
			if s.secretCols[path] && srcCol.Kind == vec.KindString && srcCol.Rows > 0 {
				srcCol = maskSecretStringColumn(&srcCol)
			}
			extBatch.Cols[i] = srcCol
		}

		emitted += int64(rows)

		return fn(0, &extBatch)
	})
}

func maskSecretStringColumn(src *vec.Column) vec.Column {
	var masked vec.Column
	masked.ResetFlat(vec.KindString, src.Rows)
	for r := 0; r < src.Rows; r++ {
		if !src.IsValid(r) {
			masked.AppendNull()

			continue
		}
		b := src.Bytes(r)
		if len(b) == 0 {
			masked.AppendString("")
		} else {
			masked.AppendString(config.RedactedSecret)
		}
	}

	return masked
}
