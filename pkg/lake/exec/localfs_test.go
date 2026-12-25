package lakeexec_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	lakeexec "github.com/lynxbase/lynxdb/pkg/lake/exec"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestLakeSource_LocalFSStoreZeroCopyMmapSidecars(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	srcStore := objstore.NewMemStore()
	localIdxStore, err := objstore.NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalFSStore: %v", err)
	}
	defer localIdxStore.Close()

	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC).UnixNano()
	const needle = "tr-localfs-mmap-needle-9999"
	for fi := range 2 {
		n := ""
		if fi == 1 {
			n = needle
		}
		pqBytes := writeMixedParquetFile(t, makeOtelRows(fi, 2400, baseTime, n), fi)
		key := "otel/part-0" + string(rune('0'+fi)) + ".parquet"
		if _, err := srcStore.Put(ctx, key, bytes.NewReader(pqBytes), objstore.PutOptions{}); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}

	// Index Parquet objects from S3 MemStore into local disk LocalFSStore.
	for _, puffin := range []bool{false, true} {
		idxDir := t.TempDir()
		idxStore, err := objstore.NewLocalFSStore(idxDir)
		if err != nil {
			t.Fatalf("NewLocalFSStore(puffin=%v): %v", puffin, err)
		}
		defer idxStore.Close()

		sum, err := indexer.IndexLake(ctx, indexer.IndexLakeConfig{
			SourceStore:  srcStore,
			IndexStore:   idxStore,
			SourceBucket: "my-lake",
			SourcePrefix: "otel/",
			Workers:      2,
			Puffin:       puffin,
		})
		if err != nil {
			t.Fatalf("IndexLake(puffin=%v): %v", puffin, err)
		}
		if sum.FilesIndexed != 2 || sum.FilesFailed != 0 {
			t.Fatalf("IndexLake(puffin=%v) summary = %+v", puffin, sum)
		}

		reg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
			Store: idxStore,
		})
		if err != nil {
			t.Fatalf("NewShadowPrefixRegistry: %v", err)
		}

		tel := &lakeexec.QueryTelemetry{}
		lakeSrc := &lakeexec.LakeSource{
			Catalog: &catalog.AutoCatalog{
				Store:  srcStore,
				Bucket: "my-lake",
			},
			Registry:    reg,
			SourceStore: srcStore,
			IndexStore:  idxStore,
			TableURI:    "s3://my-lake/otel/",
			Telemetry:   tel,
		}

		// Point lookup hits Tier 1 using mmap DirectPartSource on local .lxidx/.puffin
		// with ZERO SidecarGets over objstore.GetRange.
		plan := compilePPL(t, `source=lake | where trace_id = "`+needle+`" | fields trace_id, service_name`)
		res, err := exec.RunLake(ctx, lakeSrc, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatalf("RunLake(puffin=%v): %v", puffin, err)
		}
		if res.Rows != 1 {
			t.Fatalf("RunLake(puffin=%v) rows = %d, want 1", puffin, res.Rows)
		}
		if got := tel.SidecarGets.Load(); got != 0 {
			t.Fatalf("RunLake(puffin=%v) SidecarGets = %d, want 0 (expected zero-copy mmap DirectPartSource)", puffin, got)
		}
		if got := tel.Tier1Blocks.Load(); got == 0 {
			t.Fatalf("RunLake(puffin=%v) expected Tier1Blocks > 0, got 0", puffin)
		}
	}
}
