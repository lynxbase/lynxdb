package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"
)

type cliParquetRow struct {
	Service string `parquet:"service,dict"`
	Status  int64  `parquet:"status"`
	Latency int64  `parquet:"latency"`
	TS      int64  `parquet:"ts,timestamp(nanosecond)"`
}

func TestRunQueryFileParquetZeroCopyDirect(t *testing.T) {
	dir := t.TempDir()
	pqPath := filepath.Join(dir, "sample.parquet")
	outPath := filepath.Join(dir, "out.json")

	baseTS := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC).UnixNano()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[cliParquetRow](&buf)
	rows := []cliParquetRow{
		{Service: "auth", Status: 200, Latency: 12, TS: baseTS},
		{Service: "auth", Status: 500, Latency: 88, TS: baseTS + int64(time.Minute)},
		{Service: "checkout", Status: 200, Latency: 30, TS: baseTS + 2*int64(time.Minute)},
	}
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pqPath, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	// Point TMPDIR at a dedicated empty directory so we can assert 0 ephemeral
	// .part / database directories were created during the Parquet query!
	tmpWatch := filepath.Join(dir, "tmpwatch")
	if err := os.MkdirAll(tmpWatch, 0o750); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", tmpWatch)

	lq := localQuery{
		query:      `where status = 200 | stats count() as cnt, sum(latency) as tot by service | sort service`,
		outputFile: outPath,
	}
	if err := runQueryFile(context.Background(), lq, pqPath); err != nil {
		t.Fatalf("runQueryFile: %v", err)
	}

	// Verify 0 ephemeral files were written into TMPDIR (0 B disk write amplification).
	entries, err := os.ReadDir(tmpWatch)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 ephemeral files in TMPDIR for direct Parquet scan, found %d", len(entries))
	}

	outBytes, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(outBytes)
	if !strings.Contains(text, `"auth"`) || !strings.Contains(text, `"checkout"`) {
		t.Fatalf("unexpected CLI output: %s", text)
	}
}
