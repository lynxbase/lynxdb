package cli

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestQueryLakeCLI_FlagValidation(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantCode int
	}{
		{
			name:     "lake and file conflict",
			args:     []string{"query", "--lake", "s3://b/p/", "--file", "a.log", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "index-prefix without lake",
			args:     []string{"query", "--index-prefix", "s3://idx/p/", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "index-dir without lake",
			args:     []string{"query", "--index-dir", "/tmp/idx", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "index-prefix and index-dir conflict",
			args:     []string{"query", "--lake", "s3://b/p/", "--index-prefix", "s3://idx/p/", "--index-dir", "/tmp/idx", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "file uri rejected in query index-dir",
			args:     []string{"query", "--lake", "s3://b/p/", "--index-dir", "file:///tmp/idx", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "lake-snapshot without lake",
			args:     []string{"query", "--lake-snapshot", "42", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "no-sidecar without lake",
			args:     []string{"query", "--no-sidecar", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "invalid lake scheme",
			args:     []string{"query", "--lake", "http://b/p/", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "invalid index-prefix scheme",
			args:     []string{"query", "--lake", "s3://b/p/", "--index-prefix", "gcs://idx/p/", "stats count()"},
			wantCode: exitUsage,
		},
		{
			name:     "negative lake-snapshot",
			args:     []string{"query", "--lake", "s3://b/p/", "--lake-snapshot", "-1", "stats count()"},
			wantCode: exitUsage,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := NewRootCmd()
			cmd.SetArgs(tt.args)
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			err := cmd.Execute()
			if err == nil {
				t.Fatalf("expected error for args %v", tt.args)
			}
			prevQuiet := globalQuiet
			globalQuiet = true
			code := HandleError(cmd, err)
			globalQuiet = prevQuiet
			if code != tt.wantCode {
				t.Fatalf("HandleError(%v) = %d, want %d", err, code, tt.wantCode)
			}
		})
	}
}

func TestExecuteLakeQuery_EndToEnd(t *testing.T) {
	ctx := context.Background()
	type row struct {
		Time     int64  `parquet:"_time,timestamp(nanosecond)"`
		Severity string `parquet:"severity_text"`
		Body     string `parquet:"body"`
	}
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[row](&buf)
	if _, err := w.Write([]row{
		{Time: base + 1, Severity: "ERROR", Body: "upstream timeout"},
		{Time: base + 2, Severity: "ERROR", Body: "connection reset"},
		{Time: base + 3, Severity: "INFO", Body: "ok"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	meta, err := srcStore.Put(ctx, "otel/f1.parquet", bytes.NewReader(buf.Bytes()), objstore.PutOptions{
		ContentLength: int64(buf.Len()),
	})
	if err != nil {
		t.Fatal(err)
	}

	reg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx",
		IndexPrefix:        "otel/",
		KeyPrefix:          "otel/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	task := indexer.Task{
		SourceURI:  "s3://lake/otel/f1.parquet",
		SourceSize: meta.Size,
		SourceETag: meta.ETag,
	}
	bres, err := indexer.BuildSidecar(ctx, srcStore, idxStore, task, indexer.BuildOptions{
		IndexBucket:      "idx",
		IndexPrefix:      "otel/",
		IndexKeyPrefix:   "otel/",
		Registry:         reg,
		VBlockRows:       4096,
		MaxOverheadRatio: 1.0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Publish(ctx, task, bres.Ref); err != nil {
		t.Fatal(err)
	}
	if err := reg.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	outFile := t.TempDir() + "/out.json"
	prevFmt, prevNoStats := globalFormat, globalNoStats
	globalFormat, globalNoStats = "json", true
	defer func() { globalFormat, globalNoStats = prevFmt, prevNoStats }()

	err = executeLakeQuery(ctx, "lake", srcStore, idxStore, reg, nil, nil, lakeQueryOptions{
		query:      "stats count() by severity_text",
		lakeURI:    "s3://lake/otel/",
		outputFile: outFile,
	})
	if err != nil {
		t.Fatalf("executeLakeQuery: %v", err)
	}
}
