package apicontracts

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestQueryContractsStayInDocsAndOpenAPI(t *testing.T) {
	t.Parallel()

	fieldList := quotedFieldList(QueryStreamUnsupportedFields)
	checks := []struct {
		path     string
		snippets []string
	}{
		{
			path: "docs/site/docs/api/query.md",
			snippets: []string{
				"Unknown or duplicate body fields return `400 VALIDATION_ERROR`",
				"## Row and field restrictions",
				"### Execution timeout",
				"`QUERY_TIMEOUT` | 422",
				"`timeout` and `restrict`",
				"`json`, `ndjson`, `csv`, `tsv`, `arrow`, or `parquet`",
				fieldList + " are rejected with `400 VALIDATION_ERROR`.",
			},
		},
		{
			path: "docs/site/docs/operations/troubleshooting.md",
			snippets: []string{
				"is rejected",
				QueryStreamUnsupportedFieldsSuggestion,
				"`limit`",
				"`offset`",
				"`wait`",
				"`format`",
			},
		},
		{
			path: "docs/site/static/api/swagger.yaml",
			snippets: []string{
				"enum: [json, ndjson, csv, tsv, arrow, parquet]",
				"name: restrict",
				"name: timeout",
				"$ref: '#/components/schemas/QueryTimeout'",
				"422 QUERY_TIMEOUT",
				"`timeout` and `restrict`",
				"$ref: '#/components/schemas/Restriction'",
				"Invalid restrictions and unknown fields return `400 VALIDATION_ERROR`",
				fieldList + " are rejected with `400 VALIDATION_ERROR`.",
			},
		},
	}

	for _, check := range checks {
		check := check
		t.Run(check.path, func(t *testing.T) {
			content := readRepoFile(t, check.path)
			for _, snippet := range check.snippets {
				if !strings.Contains(content, snippet) {
					t.Fatalf("%s is missing contract snippet %q", check.path, snippet)
				}
			}
		})
	}
}

func readRepoFile(t *testing.T, rel string) string {
	t.Helper()

	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}

	root := filepath.Join(filepath.Dir(filename), "..", "..", "..")
	data, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}

	return string(data)
}

func quotedFieldList(fields []string) string {
	switch len(fields) {
	case 0:
		return ""
	case 1:
		return "`" + fields[0] + "`"
	case 2:
		return "`" + fields[0] + "` and `" + fields[1] + "`"
	default:
		quoted := make([]string, len(fields))
		for i, field := range fields {
			quoted[i] = "`" + field + "`"
		}

		return strings.Join(quoted[:len(quoted)-1], ", ") + ", and " + quoted[len(quoted)-1]
	}
}
