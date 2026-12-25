package cli

import (
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/parquet-go"
)

func TestSystemTables_CLIMultiDialectAndOutputFormats(t *testing.T) {
	baseURL := startSQLTestServer(t)

	// Run a user query first so system.query_log has a persisted/buffered finish entry,
	// then flush via SQL SYSTEM FLUSH LOGS from the CLI.
	if _, _, err := runCmd(t, "--server", baseURL, "sql", "--format", "json",
		"SELECT host, count(*) AS cnt FROM main GROUP BY host"); err != nil {
		t.Fatalf("seed user SQL query failed: %v", err)
	}
	if _, _, err := runCmd(t, "--server", baseURL, "sql", "--format", "json",
		"SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("CLI SYSTEM FLUSH LOGS failed: %v", err)
	}

	const (
		pplTables = `source=system.tables | where name = "main" | fields name, total_rows, storage_mode`
		sqlTables = `SELECT name, total_rows, storage_mode FROM system.tables WHERE name = 'main'`
	)

	// 1. JSON format parity across lynxdb query (PPL) and lynxdb sql (SQL).
	pplJSON, _, err := runCmd(t, "--server", baseURL, "query", "--format", "json", pplTables)
	if err != nil {
		t.Fatalf("PPL json failed: %v", err)
	}
	sqlJSON, _, err := runCmd(t, "--server", baseURL, "sql", "--format", "json", sqlTables)
	if err != nil {
		t.Fatalf("SQL json failed: %v", err)
	}
	for label, raw := range map[string]string{"ppl": pplJSON, "sql": sqlJSON} {
		lines := strings.Split(strings.TrimSpace(raw), "\n")
		if len(lines) != 1 {
			t.Fatalf("%s json expected 1 line, got %d:\n%s", label, len(lines), raw)
		}
		var row map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &row); err != nil {
			t.Fatalf("%s json unmarshal: %v\nraw=%s", label, err, raw)
		}
		if row["name"] != "main" || row["total_rows"] != float64(4) || row["storage_mode"] != "local" {
			t.Fatalf("%s json unexpected row: %+v", label, row)
		}
	}

	// 2. NDJSON format parity.
	for _, args := range [][]string{
		{"--server", baseURL, "query", "--format", "ndjson", pplTables},
		{"--server", baseURL, "sql", "--format", "ndjson", sqlTables},
	} {
		out, _, err := runCmd(t, args...)
		if err != nil {
			t.Fatalf("ndjson %v failed: %v", args, err)
		}
		var row map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &row); err != nil {
			t.Fatalf("ndjson decode (%v): %v\nout=%q", args, err, out)
		}
		if row["name"] != "main" || row["total_rows"] != float64(4) {
			t.Fatalf("ndjson unexpected row: %+v", row)
		}
	}

	// 3. CSV and TSV output formats.
	csvOut, _, err := runCmd(t, "--server", baseURL, "sql", "--format", "csv", sqlTables)
	if err != nil {
		t.Fatalf("SQL csv failed: %v", err)
	}
	csvRecs, err := csv.NewReader(strings.NewReader(csvOut)).ReadAll()
	if err != nil || len(csvRecs) != 2 {
		t.Fatalf("unexpected CLI CSV output: err=%v recs=%v raw=%q", err, csvRecs, csvOut)
	}
	csvMap := make(map[string]string, len(csvRecs[0]))
	for i, col := range csvRecs[0] {
		csvMap[col] = csvRecs[1][i]
	}
	if csvMap["name"] != "main" || csvMap["total_rows"] != "4" || csvMap["storage_mode"] != "local" {
		t.Fatalf("unexpected CLI CSV row: %v", csvMap)
	}

	tsvOut, _, err := runCmd(t, "--server", baseURL, "query", "--format", "tsv", pplTables)
	if err != nil {
		t.Fatalf("PPL tsv failed: %v", err)
	}
	tsvReader := csv.NewReader(strings.NewReader(tsvOut))
	tsvReader.Comma = '\t'
	tsvRecs, err := tsvReader.ReadAll()
	if err != nil || len(tsvRecs) != 2 {
		t.Fatalf("unexpected CLI TSV output: err=%v recs=%v raw=%q", err, tsvRecs, tsvOut)
	}
	tsvMap := make(map[string]string, len(tsvRecs[0]))
	for i, col := range tsvRecs[0] {
		tsvMap[col] = tsvRecs[1][i]
	}
	if tsvMap["name"] != "main" || tsvMap["total_rows"] != "4" || tsvMap["storage_mode"] != "local" {
		t.Fatalf("unexpected CLI TSV row: %v", tsvMap)
	}

	// 4. Human-readable table format + DESCRIBE system.query_log.
	tblOut, _, err := runCmd(t, "--server", baseURL, "sql", "--format", "table", "DESCRIBE system.query_log")
	if err != nil {
		t.Fatalf("SQL table DESCRIBE failed: %v", err)
	}
	for _, col := range []string{"query_id", "query_hash", "peak_memory_bytes"} {
		if !strings.Contains(tblOut, col) {
			t.Errorf("expected column %q in CLI table DESCRIBE output:\n%s", col, tblOut)
		}
	}

	// 5. Parquet file export (-o out.parquet) from system.query_log and round-trip readback.
	pqOut := filepath.Join(t.TempDir(), "query_log.parquet")
	if _, _, err := runCmd(t, "--server", baseURL, "sql", "-o", pqOut,
		"SELECT dialect, rows_returned FROM system.query_log WHERE event_type = 'finish' AND query LIKE '%FROM main%'"); err != nil {
		t.Fatalf("SQL Parquet export failed: %v", err)
	}
	type exportedQueryLogRow struct {
		Dialect      string `parquet:"dialect"`
		RowsReturned int64  `parquet:"rows_returned"`
	}
	f, err := os.Open(pqOut)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pqFile, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		t.Fatalf("open exported Parquet file: %v", err)
	}
	if pqFile.NumRows() < 1 {
		t.Fatalf("expected >= 1 row in exported query_log.parquet, got %d", pqFile.NumRows())
	}
	reader := parquet.NewGenericReader[exportedQueryLogRow](pqFile)
	defer reader.Close()
	readRows := make([]exportedQueryLogRow, 1)
	n, err := reader.Read(readRows)
	if n < 1 {
		t.Fatalf("read exported Parquet row: n=%d err=%v", n, err)
	}
	if readRows[0].Dialect != "sql" || readRows[0].RowsReturned != 3 {
		t.Fatalf("unexpected exported Parquet row: %+v", readRows[0])
	}
}
