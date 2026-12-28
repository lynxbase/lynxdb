package output

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
)

// detectFormat picks a formatter with default human-output options.
func detectFormat(format Format, rows []map[string]interface{}) Formatter {
	return DetectFormatWithOptions(format, rows, HumanTableOptions{})
}

func TestTableFormatter(t *testing.T) {
	rows := []map[string]interface{}{
		{"host": "web-01", "count": int64(42)},
		{"host": "web-02", "count": int64(17)},
	}
	var buf bytes.Buffer
	f := &TableFormatter{}
	if err := f.Format(&buf, rows); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "host") {
		t.Error("expected 'host' header")
	}
	if !strings.Contains(out, "web-01") {
		t.Error("expected 'web-01' value")
	}
	if !strings.Contains(out, "42") {
		t.Error("expected '42' value")
	}
	t.Log(out)
}

func TestTableFormatter_Empty(t *testing.T) {
	var buf bytes.Buffer
	f := &TableFormatter{}
	if err := f.Format(&buf, nil); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "No results") {
		t.Error("expected 'No results'")
	}
}

func TestJSONFormatter(t *testing.T) {
	rows := []map[string]interface{}{
		{"host": "web-01", "count": 42},
	}
	var buf bytes.Buffer
	f := &JSONFormatter{}
	if err := f.Format(&buf, rows); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, `"host":"web-01"`) && !strings.Contains(out, `"host": "web-01"`) {
		t.Errorf("expected JSON with host, got: %s", out)
	}
}

func TestCSVFormatter(t *testing.T) {
	rows := []map[string]interface{}{
		{"host": "web-01", "count": 42},
		{"host": "web-02", "count": 17},
	}
	var buf bytes.Buffer
	f := &CSVFormatter{}
	if err := f.Format(&buf, rows); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 3 { // header + 2 rows
		t.Errorf("expected 3 lines, got %d", len(lines))
	}
}

func TestRawFormatter(t *testing.T) {
	rows := []map[string]interface{}{
		{"_raw": "2025-01-15 ERROR something failed"},
	}
	var buf bytes.Buffer
	f := &RawFormatter{}
	if err := f.Format(&buf, rows); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "something failed") {
		t.Error("expected raw output")
	}
}

func TestSingleValueFormatter(t *testing.T) {
	rows := []map[string]interface{}{
		{"count": int64(1247)},
	}
	var buf bytes.Buffer
	f := &SingleValueFormatter{}
	if err := f.Format(&buf, rows); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(buf.String()) != "1247" {
		t.Errorf("expected '1247', got: %q", buf.String())
	}
}

func TestDetectFormat_JSON(t *testing.T) {
	f := detectFormat(FormatJSON, nil)
	if _, ok := f.(*JSONFormatter); !ok {
		t.Error("expected JSONFormatter")
	}
}

func TestDetectFormat_Table(t *testing.T) {
	f := detectFormat(FormatTable, nil)
	if _, ok := f.(*TableFormatter); !ok {
		t.Error("expected TableFormatter")
	}
}

func TestDetectFormat_CSV(t *testing.T) {
	f := detectFormat(FormatCSV, nil)
	if _, ok := f.(*CSVFormatter); !ok {
		t.Error("expected CSVFormatter")
	}
}

func TestDetectFormat_NDJSON(t *testing.T) {
	f := detectFormat(FormatNDJSON, nil)
	if _, ok := f.(*JSONFormatter); !ok {
		t.Errorf("expected JSONFormatter for NDJSON, got %T", f)
	}
}

func TestDetectFormat_TSV(t *testing.T) {
	f := detectFormat(FormatTSV, nil)
	if _, ok := f.(*TSVFormatter); !ok {
		t.Errorf("expected TSVFormatter, got %T", f)
	}
}

func TestTSVFormatter(t *testing.T) {
	rows := []map[string]interface{}{
		{"host": "web-01", "count": int64(42)},
		{"host": "web-02", "count": int64(17)},
	}
	var buf bytes.Buffer
	f := &TSVFormatter{}
	if err := f.Format(&buf, rows); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 3 { // header + 2 rows
		t.Fatalf("expected 3 lines, got %d: %v", len(lines), lines)
	}
	// Header should be tab-separated columns.
	header := lines[0]
	if !strings.Contains(header, "\t") {
		t.Errorf("expected tab-separated header, got: %q", header)
	}
	// Data should contain values.
	if !strings.Contains(lines[1], "web-01") {
		t.Errorf("expected 'web-01' in first data row, got: %q", lines[1])
	}
}

func TestTSVFormatter_Empty(t *testing.T) {
	var buf bytes.Buffer
	f := &TSVFormatter{}
	if err := f.Format(&buf, nil); err != nil {
		t.Fatalf("Format nil rows: %v", err)
	}
	if buf.Len() != 0 {
		t.Errorf("expected empty output for nil rows, got: %q", buf.String())
	}
}

func TestDetectFormat_Table_SingleRawValue(t *testing.T) {
	rows := []map[string]interface{}{
		{"_raw": "line1\nline2\nline3"},
	}
	f := detectFormat(FormatTable, rows)
	if _, ok := f.(*SingleValueFormatter); !ok {
		t.Errorf("expected SingleValueFormatter for single _raw row with -F table, got %T", f)
	}
}

func TestDetectFormat_Auto_SingleRawValue(t *testing.T) {
	// In non-TTY context (tests), auto mode returns JSON regardless of data shape.
	// This test verifies auto mode doesn't panic with single _raw rows.
	rows := []map[string]interface{}{
		{"_raw": "line1\nline2\nline3"},
	}
	f := detectFormat(FormatAuto, rows)
	if f == nil {
		t.Fatal("expected non-nil formatter")
	}
}

func TestDetectFormat_Table_MultiColumn_NotSingleRaw(t *testing.T) {
	rows := []map[string]interface{}{
		{"_raw": "some text", "_time": "2026-01-01T00:00:00Z"},
	}
	f := detectFormat(FormatTable, rows)
	if _, ok := f.(*TableFormatter); !ok {
		t.Errorf("expected TableFormatter for multi-column row, got %T", f)
	}
}

func TestDetectFormat_TableStyles(t *testing.T) {
	tests := []struct {
		format Format
		style  ui.TableStyle
	}{
		{FormatTable, ui.StyleBox},
		{FormatMarkdown, ui.StyleMarkdown},
	}
	for _, tt := range tests {
		f := DetectFormatWithOptions(tt.format, []map[string]interface{}{{"a": 1}}, HumanTableOptions{})
		tf, ok := f.(*TableFormatter)
		if !ok {
			t.Fatalf("%s: expected TableFormatter, got %T", tt.format, f)
		}
		if tf.Style != tt.style {
			t.Fatalf("%s: style = %d, want %d", tt.format, tf.Style, tt.style)
		}
	}
}

func TestParseFormat(t *testing.T) {
	for _, s := range []string{"", "auto", "JSON", "ndjson", "table", "Markdown", "csv", "tsv", "raw", "Parquet"} {
		if _, err := ParseFormat(s); err != nil {
			t.Errorf("%q: %v", s, err)
		}
	}
	for _, s := range []string{"box", "ascii", "vertical", "line", "G", "yaml"} {
		if _, err := ParseFormat(s); err == nil || !strings.Contains(err.Error(), "unknown output format") {
			t.Errorf("%q: got %v, want an unknown output format error", s, err)
		}
	}
}

func TestRenderTabular_PreservesColumnOrder(t *testing.T) {
	var buf bytes.Buffer
	err := RenderTabular(&buf,
		[]Column{{"zeta", "ZETA"}, {"alpha", "ALPHA"}, {"middle", "MIDDLE"}},
		[][]any{{1, 2, 3}},
		FormatCSV,
		HumanTableOptions{},
	)
	if err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if got, want := lines[0], "ZETA,ALPHA,MIDDLE"; got != want {
		t.Fatalf("header = %q, want %q", got, want)
	}
}

func TestRenderTabular_JSONUsesKeys(t *testing.T) {
	for _, format := range []Format{FormatAuto, FormatJSON, FormatNDJSON} {
		var buf bytes.Buffer
		err := RenderTabular(&buf,
			[]Column{{"zeta", "ZETA"}, {"first_event", "FIRST"}},
			[][]any{{1, "x"}, {2, nil}},
			format,
			HumanTableOptions{},
		)
		if err != nil {
			t.Fatal(err)
		}

		if got, want := buf.String(), `{"zeta":1,"first_event":"x"}`+"\n"+`{"zeta":2,"first_event":null}`+"\n"; got != want {
			t.Fatalf("%s output = %q, want %q", format, got, want)
		}
	}
}

func TestJSONFormatter_NonFiniteFloatsAsNull(t *testing.T) {
	var buf bytes.Buffer
	f := &JSONFormatter{}
	rows := []map[string]any{
		{"nan": math.NaN(), "pinf": math.Inf(1), "ninf": math.Inf(-1), "ok": 1.5},
		{"nested": []any{math.NaN(), map[string]any{"x": math.Inf(1), "y": 2.0}}},
	}
	if err := f.Format(&buf, rows); err != nil {
		t.Fatalf("JSONFormatter.Format failed on non-finite floats: %v", err)
	}
	want := `{"nan":null,"ninf":null,"ok":1.5,"pinf":null}` + "\n" +
		`{"nested":[null,{"x":null,"y":2}]}` + "\n"
	if got := buf.String(); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}

	var tbuf bytes.Buffer
	if err := RenderTabular(&tbuf, []Column{{"n", "N"}}, [][]any{{math.NaN()}, {math.Inf(1)}}, FormatNDJSON, HumanTableOptions{}); err != nil {
		t.Fatalf("RenderTabular failed on non-finite floats: %v", err)
	}
	if got, want := tbuf.String(), "{\"n\":null}\n{\"n\":null}\n"; got != want {
		t.Fatalf("RenderTabular got %q, want %q", got, want)
	}
}
