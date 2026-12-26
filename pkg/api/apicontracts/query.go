package apicontracts

import (
	"fmt"
	"strings"
)

const (
	QueryResponseFormatJSON                = "json"
	QueryFormatSuggestion                  = "Use json, ndjson, csv, tsv, arrow or parquet."
	QueryStreamUnsupportedFieldsSuggestion = "Use only q/query, from/to, earliest/latest, lang, no_cache, timeout, restrict, format and arrow_compression with /query/stream."
)

var QueryStreamUnsupportedFields = []string{
	"limit",
	"offset",
	"wait",
}

func UnsupportedQueryFormatMessage(format string) string {
	return fmt.Sprintf("unsupported format %q", format)
}

func UnsupportedQueryStreamFieldsMessage(fields []string) string {
	return fmt.Sprintf("unsupported fields for /query/stream: %s", strings.Join(fields, ", "))
}
