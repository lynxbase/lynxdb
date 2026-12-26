package encode_test

import (
	"bytes"
	"encoding/csv"
	"strconv"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestEventRowsParity(t *testing.T) {
	b, s := buildBenchStreamResult(2048)
	b.Columns = append(b.Columns, exec.NewColumn("sp\"arse", true, make([]exec.Value, b.Rows)))
	result := columnar.NewTableResult(b, s, s.Names())
	var want []byte
	for i := 1; i < b.Rows; i++ {
		if i > 1 {
			want = append(want, ',')
		}
		want = result.AppendJSON(want, i)
	}
	got := encode.AppendEventRows(nil, b, s, 1, b.Rows)
	if !bytes.Equal(got, want) {
		t.Fatal("event page differs from per-row encoding")
	}
}

func FuzzDelimited(f *testing.F) {
	f.Add("comma,\tand \"quotes\"\r\n🌎", int64(9007199254740993), 1.2345678901234567)
	f.Add("", int64(0), 0.)
	f.Fuzz(func(t *testing.T, s string, id int64, v float64) {
		b := &exec.Result{Rows: 1, Columns: []exec.Column{
			exec.NewColumn("s", false, []exec.Value{{Kind: vec.KindString, Bytes: []byte(s)}}),
			exec.NewColumn("id", false, []exec.Value{{Kind: vec.KindInt, Int: id}}),
			exec.NewColumn("v", false, []exec.Value{{Kind: vec.KindFloat, Float: v}}),
		}}
		schema := ir.ClosedSchema(ir.Column{Name: "s"}, ir.Column{Name: "id"}, ir.Column{Name: "v"}, ir.Column{Name: "missing"})
		for _, format := range []string{"csv", "tsv"} {
			var out bytes.Buffer
			e := encode.NewRegistry()[format].New(encode.StreamEncoderConfig{Writer: &out})
			defer e.Release()
			if err := e.WriteBatch(t.Context(), b, schema); err != nil {
				t.Fatal(err)
			}
			if err := e.WriteFinalLine(nil, nil); err != nil {
				t.Fatal(err)
			}
			var row []string
			if format == "csv" {
				rows, err := csv.NewReader(&out).ReadAll()
				if err != nil || len(rows) != 2 {
					t.Fatalf("rows=%q err=%v", rows, err)
				}
				row = rows[1]
				if row[0] != strings.ReplaceAll(s, "\r\n", "\n") {
					t.Fatalf("csv: %q", row)
				}
			} else {
				_, line, _ := strings.Cut(strings.TrimSuffix(out.String(), "\n"), "\n")
				row = strings.Split(line, "\t")
				escaped := strings.NewReplacer("\\", "\\\\", "\t", "\\t", "\n", "\\n", "\r", "\\r", "\x00", "\\0").Replace(s)
				if row[0] != escaped {
					t.Fatalf("tsv: %q", row)
				}
			}
			if len(row) != 4 || row[1] != strconv.FormatInt(id, 10) || row[3] != "" {
				t.Fatalf("%s: %q", format, row)
			}
			if parsed, err := strconv.ParseFloat(row[2], 64); err != nil || parsed != v && v == v {
				t.Fatalf("float %q != %g", row[2], v)
			}
		}
	})
}

func TestExportWritersReset(t *testing.T) {
	registry := encode.NewRegistry()
	for _, format := range []string{"arrow", "parquet"} {
		for _, field := range []string{"value", "value", "other"} {
			for _, value := range []string{"first-private-value", "new"} {
				b := &exec.Result{Rows: 1, Columns: []exec.Column{exec.NewColumn(field, false, []exec.Value{{Kind: vec.KindString, Bytes: []byte(value)}})}}
				var out bytes.Buffer
				enc := registry[format].New(encode.StreamEncoderConfig{Writer: &out})
				if err := enc.WriteBatch(t.Context(), b, ir.OpenSchema()); err != nil {
					t.Fatal(err)
				}
				if err := enc.WriteFinalLine(nil, nil); err != nil {
					t.Fatal(err)
				}
				enc.Release()
				if value == "new" && bytes.Contains(out.Bytes(), []byte("first-private-value")) {
					t.Fatalf("%s retained a previous value", format)
				}
				if !bytes.Contains(out.Bytes(), []byte(field)) {
					t.Fatalf("%s missing %s", format, field)
				}
			}
		}
	}
}

func TestExportRejectsLateFieldsWithoutFooter(t *testing.T) {
	for _, format := range []string{"csv", "tsv", "arrow", "parquet"} {
		var out bytes.Buffer
		e := encode.NewRegistry()[format].New(encode.StreamEncoderConfig{Writer: &out})
		b := &exec.Result{Rows: 1, Columns: []exec.Column{exec.NewColumn("first", false, []exec.Value{{Kind: vec.KindInt, Int: 1}})}}
		if err := e.WriteBatch(t.Context(), b, ir.OpenSchema()); err != nil {
			t.Fatal(err)
		}
		b.Columns[0].Name = "late"
		if err := e.WriteBatch(t.Context(), b, ir.OpenSchema()); err == nil || e.WriteErr() != nil {
			t.Fatalf("%s schema error=%v transport error=%v", format, err, e.WriteErr())
		}
		e.Release()
	}
}
