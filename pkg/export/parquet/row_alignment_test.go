package parquet_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"sort"
	"testing"

	pq "github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/export"
	pqexport "github.com/lynxbase/lynxdb/pkg/export/parquet"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TestParquetExporter_RowAlignmentFourRowFixture is the regression test for
// issue #509: exporting the four-row fixture must preserve every row's complete
// tuple (strings and integers) rather than shifting string columns by one row.
func TestParquetExporter_RowAlignmentFourRowFixture(t *testing.T) {
	type record struct {
		service string
		status  int64
		traceID string
		message string
	}
	input := []record{
		{"api", 403, "a1", "access denied"},
		{"api", 403, "b2", "access denied"},
		{"billing", 403, "c3", "access denied"},
		{"api", 200, "d4", "ok"},
	}

	names := []string{"service", "status", "trace_id", "message"}
	cols := make([]exec.Column, len(names))
	for ci, name := range names {
		vals := make([]exec.Value, len(input))
		for ri, rec := range input {
			switch name {
			case "service":
				vals[ri] = exec.Value{Kind: vec.KindString, Bytes: []byte(rec.service)}
			case "status":
				vals[ri] = exec.Value{Kind: vec.KindInt, Int: rec.status}
			case "trace_id":
				vals[ri] = exec.Value{Kind: vec.KindString, Bytes: []byte(rec.traceID)}
			case "message":
				vals[ri] = exec.Value{Kind: vec.KindString, Bytes: []byte(rec.message)}
			}
		}
		cols[ci] = exec.NewColumn(name, false, vals)
	}
	batch := &exec.Result{Columns: cols, Rows: len(input)}
	schema := ir.ClosedSchema(
		ir.Column{Name: "service", Type: ir.String},
		ir.Column{Name: "status", Type: ir.Int},
		ir.Column{Name: "trace_id", Type: ir.String},
		ir.Column{Name: "message", Type: ir.String},
	)

	var buf bytes.Buffer
	sink := export.NewWriterSink(&buf, "auth.parquet")
	exp, err := pqexport.NewExporter(sink, pqexport.Options{
		Destination: "auth.parquet",
		Compression: export.CompressionZstd,
		SingleFile:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	exp.LockInitialSchema(schema)
	if err := exp.ConsumeBatch(context.Background(), 0, batch, schema); err != nil {
		t.Fatalf("ConsumeBatch: %v", err)
	}
	res, err := exp.Finish(context.Background(), schema)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if res.Rows != int64(len(input)) {
		t.Fatalf("exported rows = %d, want %d", res.Rows, len(input))
	}

	pf, err := pq.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("open parquet: %v", err)
	}
	columnNames := pf.Schema().Columns()
	reader := pq.NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	got := make(map[string]record)
	rows := make([]pq.Row, 16)
	for {
		n, err := reader.ReadRows(rows)
		for _, row := range rows[:n] {
			var rec record
			row.Range(func(col int, values []pq.Value) bool {
				if values[0].DefinitionLevel() == 0 {
					t.Errorf("unexpected null in column %v", columnNames[col])
					return true
				}
				switch columnNames[col][0] {
				case "service":
					rec.service = string(values[0].ByteArray())
				case "status":
					rec.status = values[0].Int64()
				case "trace_id":
					rec.traceID = string(values[0].ByteArray())
				case "message":
					rec.message = string(values[0].ByteArray())
				}
				return true
			})
			if _, dup := got[rec.traceID]; dup {
				t.Fatalf("duplicate or empty trace_id %q", rec.traceID)
			}
			got[rec.traceID] = rec
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
	}

	if len(got) != len(input) {
		t.Fatalf("read %d rows, want %d: %v", len(got), len(input), got)
	}
	for _, want := range input {
		if wantRec, ok := got[want.traceID]; !ok || wantRec != want {
			t.Errorf("trace_id %q = %+v, want %+v", want.traceID, wantRec, want)
		}
	}
	var traceIDs []string
	for id := range got {
		traceIDs = append(traceIDs, id)
	}
	sort.Strings(traceIDs)
	if want := []string{"a1", "b2", "c3", "d4"}; !reflect.DeepEqual(traceIDs, want) {
		t.Fatalf("trace IDs = %v, want %v", traceIDs, want)
	}
}
