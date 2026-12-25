package ppl_test

import (
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestPPLIntoCommandCompileAndPlan(t *testing.T) {
	q := `source=otel_logs | where severity = "ERROR" | fields _time, service, host, trace_id, body | into "s3://my-bucket/eval-sets/2026-12/" format=parquet compression=zstd partition_by=(service) max_file_size=256mb bloom_columns=(trace_id) row_group_rows=65536 max_open_writers=16 write_success_manifest=true`
	c, err := query.Compile(q)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	exp, ok := c.Plan.Root.(*ir.Export)
	if !ok {
		t.Fatalf("root = %T, want *ir.Export", c.Plan.Root)
	}
	if exp.Destination != "s3://my-bucket/eval-sets/2026-12/" {
		t.Errorf("Destination = %q", exp.Destination)
	}
	if exp.Format != "parquet" || exp.Compression != "zstd" {
		t.Errorf("format=%q compression=%q", exp.Format, exp.Compression)
	}
	if exp.MaxFileSize != 256<<20 {
		t.Errorf("MaxFileSize = %d, want %d", exp.MaxFileSize, 256<<20)
	}
	if exp.RowGroupRows != 65536 || exp.MaxOpenWriters != 16 || !exp.WriteSuccessManifest {
		t.Errorf("unexpected options: %+v", exp)
	}
	if len(exp.PartitionBy) != 1 || exp.PartitionBy[0] != "service" {
		t.Errorf("PartitionBy = %v", exp.PartitionBy)
	}
	if len(exp.BloomColumns) != 1 || exp.BloomColumns[0] != "trace_id" {
		t.Errorf("BloomColumns = %v", exp.BloomColumns)
	}

	// Verify eventOrder did NOT inject an implicit _time DESC sort below Export.
	hasSort := false
	ir.WalkPlan(exp.Input, func(n ir.Node) bool {
		if _, ok := n.(*ir.Sort); ok {
			hasSort = true
		}
		return true
	})
	if hasSort {
		t.Fatalf("expected no implicit _time DESC sort under Export; plan:\n%s", query.Explain(c))
	}
}

func TestPPLIntoMustBeFinalCommand(t *testing.T) {
	_, err := query.Compile(`source=main | into "file:///tmp/out/" | head 10`)
	if err == nil || !strings.Contains(err.Error(), "final command") {
		t.Fatalf("got err=%v, want final command error", err)
	}
}
