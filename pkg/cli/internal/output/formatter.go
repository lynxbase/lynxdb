// Package output provides formatters for query results.
package output

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/term"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
)

// Format represents an output format.
type Format string

const (
	FormatAuto     Format = "auto"
	FormatTable    Format = "table"
	FormatJSON     Format = "json"
	FormatNDJSON   Format = "ndjson" // Alias for JSON — JSONFormatter already outputs NDJSON.
	FormatCSV      Format = "csv"
	FormatTSV      Format = "tsv"
	FormatRaw      Format = "raw"
	FormatMarkdown Format = "markdown"
	FormatParquet  Format = "parquet"
)

// Formats lists every output format.
var Formats = []Format{FormatAuto, FormatJSON, FormatNDJSON, FormatTable, FormatMarkdown, FormatCSV, FormatTSV, FormatRaw, FormatParquet}

// ParseFormat returns the output format named s, matched regardless of
// case; an empty s is auto.
func ParseFormat(s string) (Format, error) {
	f := normalizeFormat(Format(s))
	for _, known := range Formats {
		if f == known {
			return f, nil
		}
	}
	names := make([]string, len(Formats))
	for i, known := range Formats {
		names[i] = string(known)
	}

	return "", fmt.Errorf("unknown output format %q; use %s", s, strings.Join(names, ", "))
}

// Formatter writes query results to an output writer.
type Formatter interface {
	Format(w io.Writer, rows []map[string]interface{}) error
}

// HumanTableOptions controls TTY-only table rendering. Machine formats ignore it.
type HumanTableOptions struct {
	Theme     *ui.Theme
	Compact   bool
	Width     int
	MaxWidth  int
	Style     ui.TableStyle
	MaxRows   int
	NullValue string
}

// isTTY reports whether f is a terminal.
func isTTY(f *os.File) bool {
	return term.IsTerminal(int(f.Fd()))
}

// DetectFormatWithOptions chooses the best formatter with optional human-output
// rendering controls. JSON/CSV/TSV/raw remain byte-compatible.
func DetectFormatWithOptions(format Format, rows []map[string]interface{}, opts HumanTableOptions) Formatter {
	t := opts.Theme
	format = normalizeFormat(format)
	if format == FormatParquet {
		return &ParquetFormatter{}
	}

	// Detect glimpse output (has __glimpse_result column).
	if isGlimpseResult(rows) {
		switch format {
		case FormatJSON, FormatNDJSON:
			return &GlimpseJSONFormatter{}
		case FormatCSV:
			return &GlimpseCSVFormatter{}
		default:
			if !isTTY(os.Stdout) {
				return &GlimpseJSONFormatter{}
			}

			return &GlimpseTTYFormatter{}
		}
	}

	switch format {
	case FormatTable, FormatMarkdown:
		if len(rows) == 1 && len(rows[0]) == 1 {
			if _, ok := rows[0]["_raw"]; ok {
				return &SingleValueFormatter{}
			}
		}

		return &TableFormatter{
			Theme:     t,
			Compact:   opts.Compact,
			Width:     opts.effectiveWidth(),
			Style:     tableStyleForFormat(format, opts.Style),
			MaxRows:   opts.MaxRows,
			NullValue: opts.NullValue,
		}
	case FormatJSON, FormatNDJSON:
		return &JSONFormatter{}
	case FormatCSV:
		return &CSVFormatter{}
	case FormatTSV:
		return &TSVFormatter{}
	case FormatRaw:
		return &RawFormatter{}
	default: // auto
		if !isTTY(os.Stdout) {
			return &JSONFormatter{}
		}
		if len(rows) == 1 && len(rows[0]) == 1 {
			return &SingleValueFormatter{}
		}

		return &TableFormatter{
			Theme:     t,
			Compact:   opts.Compact,
			Width:     opts.effectiveWidth(),
			Style:     tableStyleForFormat(format, opts.Style),
			MaxRows:   opts.MaxRows,
			NullValue: opts.NullValue,
		}
	}
}

func normalizeFormat(format Format) Format {
	if format == "" {
		return FormatAuto
	}

	return Format(strings.ToLower(string(format)))
}

func tableStyleForFormat(format Format, fallback ui.TableStyle) ui.TableStyle {
	if format == FormatMarkdown {
		return ui.StyleMarkdown
	}

	return fallback
}

func (opts HumanTableOptions) effectiveWidth() int {
	if opts.MaxWidth > 0 {
		return opts.MaxWidth
	}

	return opts.Width
}

// isGlimpseResult checks if rows contain glimpse output.
func isGlimpseResult(rows []map[string]interface{}) bool {
	if len(rows) != 1 {
		return false
	}
	_, ok := rows[0]["__glimpse_result"]

	return ok
}

// TableFormatter outputs aligned table format using lipgloss/table.
// When Theme is set, headers are styled bold and separators use "─" characters.
type TableFormatter struct {
	Theme     *ui.Theme
	Compact   bool
	Width     int
	Style     ui.TableStyle
	MaxRows   int
	NullValue string
}

func (f *TableFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	if len(rows) == 0 {
		fmt.Fprintln(w, "No results.")

		return nil
	}

	// Collect columns in deterministic order.
	cols := collectColumns(rows)

	// Build a themed table. Use a plain theme when none provided.
	theme := f.Theme
	if theme == nil {
		theme = ui.NewTheme(w, true)
	}

	kinds := inferColumnKinds(rows, cols)
	tbl := ui.NewTable(theme).
		SetColumns(cols...).
		SetColumnKinds(kinds...).
		SetCompact(f.Compact).
		SetStyle(f.Style).
		SetMaxRows(f.MaxRows).
		SetNullValue(f.NullValue)
	if f.Width > 0 {
		tbl.SetTerminalWidth(f.Width)
	}

	for _, row := range rows {
		vals := make([]string, len(cols))
		for i, col := range cols {
			vals[i] = formatHumanValue(row[col], kinds[i], theme, f.NullValue)
		}
		tbl.AddRow(vals...)
	}

	_, err := fmt.Fprint(w, tbl.String())

	return err
}

// sanitizeJSONValue replaces non-finite float values (NaN, +Inf, -Inf) with
// nil so encoding/json emits JSON null, matching the HTTP API encoder.
func sanitizeJSONValue(v any) any {
	s, _ := sanitizeJSON(v)
	return s
}

func sanitizeJSON(v any) (any, bool) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, true
		}
		return v, false
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return nil, true
		}
		return v, false
	case map[string]any:
		var out map[string]any
		for k, val := range x {
			s, changed := sanitizeJSON(val)
			if changed && out == nil {
				out = maps.Clone(x)
			}
			if out != nil {
				out[k] = s
			}
		}
		if out != nil {
			return out, true
		}
		return v, false
	case []any:
		var out []any
		for i, val := range x {
			s, changed := sanitizeJSON(val)
			if changed && out == nil {
				out = make([]any, len(x))
				copy(out, x[:i])
			}
			if out != nil {
				out[i] = s
			}
		}
		if out != nil {
			return out, true
		}
		return v, false
	default:
		return v, false
	}
}

// JSONFormatter outputs newline-delimited JSON.
type JSONFormatter struct{}

func (f *JSONFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	enc := json.NewEncoder(w)
	for _, row := range rows {
		if err := enc.Encode(sanitizeJSONValue(row)); err != nil {
			return err
		}
	}

	return nil
}

// CSVFormatter outputs RFC 4180 CSV.
type CSVFormatter struct{}

func (f *CSVFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	if len(rows) == 0 {
		return nil
	}
	cols := collectColumns(rows)
	cw := csv.NewWriter(w)

	// Header.
	if err := cw.Write(cols); err != nil {
		return err
	}

	// Rows.
	record := make([]string, len(cols))
	for _, row := range rows {
		for i, col := range cols {
			record[i] = formatExactValue(row[col])
		}
		if err := cw.Write(record); err != nil {
			return err
		}
	}
	cw.Flush()

	return cw.Error()
}

// TSVFormatter outputs tab-separated values with a header row.
type TSVFormatter struct{}

func (f *TSVFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	if len(rows) == 0 {
		return nil
	}

	cols := collectColumns(rows)
	vals := make([]string, len(cols))

	// Header.
	for i, col := range cols {
		vals[i] = quoteTSVField(col)
	}
	if _, err := fmt.Fprintln(w, strings.Join(vals, "\t")); err != nil {
		return err
	}

	// Rows.
	for _, row := range rows {
		for i, col := range cols {
			vals[i] = quoteTSVField(formatExactValue(row[col]))
		}

		if _, err := fmt.Fprintln(w, strings.Join(vals, "\t")); err != nil {
			return err
		}
	}

	return nil
}

func quoteTSVField(s string) string {
	// Only a leading quote starts a quoted field in the TSV reader.
	if strings.HasPrefix(s, `"`) || strings.ContainsAny(s, "\t\r\n") {
		return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
	}

	return s
}

// RawFormatter outputs raw text (one line per row, tab-separated).
type RawFormatter struct{}

func (f *RawFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	for _, row := range rows {
		if raw, ok := row["_raw"]; ok {
			s := formatExactValue(raw)
			if s != "" {
				fmt.Fprintln(w, s)
			} else {
				// An empty _raw prints the other fields of the row.
				writeFieldValueLine(w, row)
			}
		} else {
			writeFieldValueLine(w, row)
		}
	}

	return nil
}

// writeFieldValueLine writes a tab-separated field=value line for a row,
// sorted alphabetically for deterministic output.
func writeFieldValueLine(w io.Writer, row map[string]interface{}) {
	parts := make([]string, 0, len(row))
	for k, v := range row {
		parts = append(parts, k+"="+formatExactValue(v))
	}
	sort.Strings(parts)
	fmt.Fprintln(w, strings.Join(parts, "\t"))
}

// SingleValueFormatter outputs a single value with formatting.
type SingleValueFormatter struct{}

func (f *SingleValueFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	if len(rows) != 1 || len(rows[0]) != 1 {
		return (&TableFormatter{}).Format(w, rows)
	}
	for _, v := range rows[0] {
		fmt.Fprintln(w, formatValue(v))
	}

	return nil
}

// builtinFieldOrder defines the canonical display order for LynxDB internal
// fields. These always appear first (in this order) when present, followed
// by user-defined fields in alphabetical order. This guarantees deterministic
// column ordering across runs — Go map iteration is randomized, so we must
// never rely on insertion order.
var builtinFieldOrder = [...]string{
	"_time",
	"_raw",
	"index",
	"_source",
	"_sourcetype",
	"source",
	"sourcetype",
	"host",
}

// builtinFieldRank maps builtin field names to their sort priority.
// Lower rank = appears first. Populated once at package init time would be
// the obvious choice, but we avoid init() per project convention; a package-
// level var with a helper is equivalent and testable.
var builtinFieldRank = func() map[string]int {
	m := make(map[string]int, len(builtinFieldOrder))
	for i, name := range builtinFieldOrder {
		m[name] = i
	}

	return m
}()

// collectColumns extracts column names in a deterministic order:
//  1. LynxDB built-in fields in canonical order (_time, _raw, index, source, …)
//  2. User-defined (schema-on-read) fields in alphabetical order
func collectColumns(rows []map[string]interface{}) []string {
	seen := make(map[string]struct{})
	for _, row := range rows {
		for k := range row {
			seen[k] = struct{}{}
		}
	}

	// Partition into builtin (ordered) and user (alphabetical).
	builtins := make([]string, 0, len(builtinFieldOrder))
	user := make([]string, 0, len(seen))

	for col := range seen {
		if _, ok := builtinFieldRank[col]; ok {
			builtins = append(builtins, col)
		} else {
			user = append(user, col)
		}
	}

	// Sort builtins by their canonical rank.
	sort.Slice(builtins, func(i, j int) bool {
		return builtinFieldRank[builtins[i]] < builtinFieldRank[builtins[j]]
	})
	// Sort user fields alphabetically for determinism.
	sort.Strings(user)

	return append(builtins, user...)
}

// formatExactValue preserves the server's number text and writes local
// floats with enough digits to read back as the same value.
func formatExactValue(v interface{}) string {
	if v == nil {
		return ""
	}
	if f, ok := v.(float64); ok {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}

	return fmt.Sprint(v)
}

func formatValue(v interface{}) string {
	if n, ok := v.(json.Number); ok && strings.ContainsAny(n.String(), ".eE") {
		if f, err := n.Float64(); err == nil {
			v = f
		}
	}
	if f, ok := v.(float64); ok {
		if f == float64(int64(f)) {
			return strconv.FormatInt(int64(f), 10)
		}

		return fmt.Sprintf("%.4g", f)
	}

	return formatExactValue(v)
}

func inferColumnKinds(rows []map[string]interface{}, cols []string) []ui.ColumnKind {
	kinds := make([]ui.ColumnKind, len(cols))
	for i, col := range cols {
		name := strings.ToLower(col)
		switch {
		case strings.Contains(name, "duration") || strings.HasSuffix(name, "_ms") || name == "took" || name == "elapsed":
			kinds[i] = ui.ColumnDuration
		case strings.Contains(name, "bytes") || strings.Contains(name, "size"):
			kinds[i] = ui.ColumnBytes
		default:
			kinds[i] = ui.ColumnAuto
		}
		for _, row := range rows {
			if v, ok := row[col]; ok && v != nil {
				if kinds[i] == ui.ColumnAuto && isNumericValue(v) {
					kinds[i] = ui.ColumnNumber
				}
				break
			}
		}
		if kinds[i] == ui.ColumnAuto {
			kinds[i] = ui.ColumnText
		}
	}

	return kinds
}

func isNumericValue(v interface{}) bool {
	switch v.(type) {
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64, json.Number:
		return true
	default:
		return false
	}
}

func formatHumanValue(v interface{}, kind ui.ColumnKind, theme *ui.Theme, nullValue string) string {
	s := formatValue(v)
	if s == "" && nullValue != "" {
		return nullValue
	}
	if s == "" || theme == nil {
		return s
	}

	switch kind {
	case ui.ColumnNumber:
		if isNumericValue(v) {
			s = groupInteger(s)
		}

		return theme.JSONNum.Render(s)
	case ui.ColumnDuration:
		if n, ok := numericFloat(v); ok {
			s = time.Duration(n * float64(time.Millisecond)).Round(time.Millisecond).String()
		}

		return theme.Info.Render(s)
	case ui.ColumnBytes:
		if n, ok := numericFloat(v); ok {
			s = formatBytesHuman(int64(n))
		}

		return theme.Accent.Render(s)
	default:
		return s
	}
}

func numericFloat(v interface{}) (float64, bool) {
	if n, ok := v.(json.Number); ok {
		f, err := n.Float64()
		return f, err == nil
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return float64(rv.Int()), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return float64(rv.Uint()), true
	case reflect.Float32, reflect.Float64:
		return rv.Float(), true
	default:
		return 0, false
	}
}

// Group the decimal digits directly so large integers never pass through float64.
func groupInteger(text string) string {
	s, negative := strings.CutPrefix(text, "-")
	if len(s) <= 3 {
		return text
	}
	var b strings.Builder
	if negative {
		b.WriteByte('-')
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return text
		}
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteByte(s[i])
	}

	return b.String()
}

func formatBytesHuman(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GB", float64(n)/float64(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/float64(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(n)/float64(1<<10))
	default:
		return fmt.Sprintf("%d B", n)
	}
}

// GlimpseTTYFormatter prints the pre-rendered ASCII table from _raw for TTY output.
type GlimpseTTYFormatter struct{}

func (f *GlimpseTTYFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	if len(rows) == 0 {
		return nil
	}
	raw, ok := rows[0]["_raw"]
	if !ok {
		return nil
	}
	fmt.Fprintln(w, formatValue(raw))

	return nil
}

// GlimpseJSONFormatter outputs the structured glimpse result as JSON.
type GlimpseJSONFormatter struct{}

func (f *GlimpseJSONFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	if len(rows) == 0 {
		return nil
	}
	raw, ok := rows[0]["__glimpse_result"]
	if !ok {
		// Fallback to raw.
		raw, ok = rows[0]["_raw"]
		if !ok {
			return nil
		}
		_, err := fmt.Fprintln(w, formatValue(raw))

		return err
	}

	// Pretty-print the structured JSON.
	var parsed interface{}
	s := fmt.Sprintf("%v", raw)
	if err := json.Unmarshal([]byte(s), &parsed); err != nil {
		_, err := fmt.Fprintln(w, s)

		return err
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")

	return enc.Encode(parsed)
}

// GlimpseCSVFormatter outputs the structured glimpse fields as CSV rows.
type GlimpseCSVFormatter struct{}

func (f *GlimpseCSVFormatter) Format(w io.Writer, rows []map[string]interface{}) error {
	if len(rows) == 0 {
		return nil
	}
	raw, ok := rows[0]["__glimpse_result"]
	if !ok {
		raw = rows[0]["_raw"]
		_, err := fmt.Fprintln(w, formatValue(raw))

		return err
	}

	s := fmt.Sprintf("%v", raw)
	var result struct {
		Fields []struct {
			Name        string  `json:"name"`
			Type        string  `json:"type"`
			CoveragePct float64 `json:"coverage_pct"`
			NullPct     float64 `json:"null_pct"`
			Cardinality int     `json:"cardinality"`
		} `json:"fields"`
		Sampled   int   `json:"sampled"`
		ElapsedMs int64 `json:"elapsed_ms"`
	}
	if err := json.Unmarshal([]byte(s), &result); err != nil {
		_, err := fmt.Fprintln(w, formatValue(raw))

		return err
	}

	cw := csv.NewWriter(w)
	defer cw.Flush()
	_ = cw.Write([]string{"field", "type", "coverage_pct", "null_pct", "cardinality"})
	for _, f := range result.Fields {
		card := ""
		if f.Cardinality > 0 {
			card = fmt.Sprintf("%d", f.Cardinality)
		}
		_ = cw.Write([]string{
			f.Name,
			f.Type,
			fmt.Sprintf("%.1f", f.CoveragePct),
			fmt.Sprintf("%.1f", f.NullPct),
			card,
		})
	}

	return cw.Error()
}
