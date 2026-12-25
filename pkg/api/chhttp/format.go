// Package chhttp implements a ClickHouse-compatible HTTP wire-protocol adapter
// on top of pkg/api/transport. It supports TabSeparated, TabSeparatedWithNames,
// CSV, CSVWithNames, JSONEachRow, JSONCompact, and JSON streaming outputs,
// authentication via Bearer, Basic, and X-ClickHouse-Key, and metadata probes
// used by ClickBench, Grafana, Superset, and clickhouse-client.
package chhttp

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
)

// Format identifies a ClickHouse HTTP output format.
type Format uint8

const (
	FormatTabSeparated Format = iota
	FormatTabSeparatedWithNames
	FormatCSV
	FormatCSVWithNames
	FormatJSONEachRow
	FormatJSONCompact
	FormatJSON
)

// CanonicalName returns the ClickHouse canonical format name used in
// X-ClickHouse-Format response headers.
func (f Format) CanonicalName() string {
	switch f {
	case FormatTabSeparated:
		return "TabSeparated"
	case FormatTabSeparatedWithNames:
		return "TabSeparatedWithNames"
	case FormatCSV:
		return "CSV"
	case FormatCSVWithNames:
		return "CSVWithNames"
	case FormatJSONEachRow:
		return "JSONEachRow"
	case FormatJSONCompact:
		return "JSONCompact"
	case FormatJSON:
		return "JSON"
	default:
		return "TabSeparated"
	}
}

// ContentType returns the HTTP Content-Type header for f.
func (f Format) ContentType() string {
	switch f {
	case FormatTabSeparated, FormatTabSeparatedWithNames:
		return "text/tab-separated-values; charset=UTF-8"
	case FormatCSV, FormatCSVWithNames:
		return "text/csv; charset=UTF-8"
	case FormatJSONEachRow:
		return "application/x-ndjson; charset=UTF-8"
	case FormatJSONCompact, FormatJSON:
		return "application/json; charset=UTF-8"
	default:
		return "text/tab-separated-values; charset=UTF-8"
	}
}

// ParseFormat resolves a ClickHouse format name (case-insensitive, including
// TSV / TSVWithNames aliases). An empty name defaults to TabSeparated.
func ParseFormat(name string) (Format, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "tabseparated", "tsv":
		return FormatTabSeparated, nil
	case "tabseparatedwithnames", "tsvwithnames":
		return FormatTabSeparatedWithNames, nil
	case "csv":
		return FormatCSV, nil
	case "csvwithnames":
		return FormatCSVWithNames, nil
	case "jsoneachrow", "ndjson":
		return FormatJSONEachRow, nil
	case "jsoncompact":
		return FormatJSONCompact, nil
	case "json":
		return FormatJSON, nil
	default:
		return FormatTabSeparated, fmt.Errorf("unknown format %s", strings.TrimSpace(name))
	}
}

// Summary holds execution counters emitted in X-ClickHouse-Summary and in
// JSON / JSONCompact statistics blocks.
type Summary struct {
	ReadRows   int64
	ReadBytes  int64
	ResultRows int64
	ElapsedNS  int64
}

// WriteResult streams res directly into w in format using pooled 64 KiB chunk
// buffers without materializing intermediate []map[string]any slices.
func WriteResult(ctx context.Context, w io.Writer, res *columnar.Result, format Format, summary Summary) error {
	table, schema := res.Table()
	rows := res.RowsSlice()
	opts := encode.StreamOptions{
		Columns:        res.Columns,
		Schema:         schema,
		Start:          0,
		End:            res.Len(),
		NullText:       `\N`,
		ElapsedSeconds: float64(summary.ElapsedNS) / 1e9,
		RowsRead:       summary.ReadRows,
		BytesRead:      summary.ReadBytes,
	}

	switch format {
	case FormatTabSeparated:
		return encode.WriteTSV(ctx, w, table, rows, opts)
	case FormatTabSeparatedWithNames:
		opts.WithNames = true
		return encode.WriteTSV(ctx, w, table, rows, opts)
	case FormatCSV:
		return encode.WriteCSV(ctx, w, table, rows, opts)
	case FormatCSVWithNames:
		opts.WithNames = true
		return encode.WriteCSV(ctx, w, table, rows, opts)
	case FormatJSONEachRow:
		return encode.WriteJSONEachRow(ctx, w, table, rows, opts)
	case FormatJSONCompact:
		return encode.WriteClickHouseJSON(ctx, w, table, rows, opts, true)
	case FormatJSON:
		return encode.WriteClickHouseJSON(ctx, w, table, rows, opts, false)
	default:
		return encode.WriteTSV(ctx, w, table, rows, opts)
	}
}
