package indexer

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestShadowPrefixRegistryFallbackHeadProbePuffin(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	pqBytes := makeOTelParquetBytes(t, 1, 1024, true)
	srcStore := objstore.NewMemStore()
	meta, err := srcStore.Put(ctx, "otel/part_puffin.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idxStore := objstore.NewMemStore()

	writerReg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx-bucket",
		IndexPrefix:        "shadow/",
		KeyPrefix:          "shadow/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	task := Task{
		SourceURI:  "s3://src-bucket/otel/part_puffin.parquet",
		SourceSize: meta.Size,
		SourceETag: meta.ETag,
	}

	// Build and upload a Puffin sidecar WITHOUT flushing _lxidx_manifest/CURRENT
	// (simulating ack_mode: "sidecar" + puffin: true before background manifest flush).
	res, err := BuildSidecar(ctx, srcStore, idxStore, task, BuildOptions{
		Registry:         writerReg,
		Puffin:           true,
		MaxOverheadRatio: 0.50,
	})
	if err != nil {
		t.Fatalf("BuildSidecar Puffin: %v", err)
	}

	// Reader registry with FallbackHeadProbe=true and FallbackPuffin=true must
	// discover the .puffin object via HEAD and set IsPuffin + PuffinOffset.
	readerReg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:             idxStore,
		IndexBucket:       "idx-bucket",
		IndexPrefix:       "shadow/",
		KeyPrefix:         "shadow/",
		FallbackHeadProbe: true,
		FallbackPuffin:    true,
	})
	if err != nil {
		t.Fatal(err)
	}

	found, err := readerReg.Lookup(ctx, []Task{task})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	ref, ok := found[task.SourceURI]
	if !ok {
		t.Fatalf("Lookup missed Puffin sidecar with FallbackHeadProbe+FallbackPuffin: %+v", found)
	}
	if !ref.IsPuffin || ref.PuffinOffset != puffinBlobFixedOffset || ref.SidecarSize != res.Ref.SidecarSize || !strings.HasSuffix(ref.SidecarURI, ".puffin") {
		t.Fatalf("unexpected Puffin fallback SidecarRef: got %+v, built %+v", ref, res.Ref)
	}
	// FallbackHeadProbe must also stage the discovered orphaned sidecar in r.pending
	// so Flush compacts it into _lxidx_manifest/CURRENT for --lake readers.
	if pending := readerReg.PendingCount(); pending != 1 {
		t.Fatalf("readerReg.PendingCount() after FallbackHeadProbe = %d, want 1", pending)
	}
	if err := readerReg.Flush(ctx); err != nil {
		t.Fatalf("readerReg.Flush: %v", err)
	}
	if readerReg.Epoch() != 1 || readerReg.PendingCount() != 0 {
		t.Fatalf("after Flush: epoch=%d pending=%d, want 1 and 0", readerReg.Epoch(), readerReg.PendingCount())
	}

	// Standard query registry (FallbackHeadProbe: false) now resolves the Puffin
	// sidecar directly from _lxidx_manifest/CURRENT with 0 HEAD probes.
	faultIdx := objstore.NewFaultStore(idxStore)
	queryReg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:             faultIdx,
		IndexBucket:       "idx-bucket",
		IndexPrefix:       "shadow/",
		KeyPrefix:         "shadow/",
		FallbackHeadProbe: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	qFound, err := queryReg.Lookup(ctx, []Task{task})
	if err != nil {
		t.Fatalf("queryReg.Lookup: %v", err)
	}
	qRef, ok := qFound[task.SourceURI]
	_, _, heads, _, _ := faultIdx.Counts()
	if !ok || !qRef.IsPuffin || qRef.PuffinOffset != puffinBlobFixedOffset || heads != 0 {
		t.Fatalf("queryReg resolved ref=%+v ok=%v heads=%d, want Puffin ref with 0 HEADs", qRef, ok, heads)
	}

	rawPuffin, _, err := idxStore.Get(ctx, readerReg.SidecarKey(task, true), objstore.GetOptions{})
	if err != nil {
		t.Fatalf("Get puffin: %v", err)
	}
	pix, err := lxidx.OpenPuffin(ctx, &directBytesSource{data: rawPuffin}, lxidx.SourceBinding{
		URI:  task.SourceURI,
		Size: task.SourceSize,
		ETag: objstore.NormalizeETag(task.SourceETag),
	}, nil)
	if err != nil {
		t.Fatalf("OpenPuffin from fallback ref: %v", err)
	}
	defer pix.Close()
	if pix.Hotcache().SourceRows != 1024 {
		t.Fatalf("SourceRows = %d, want 1024", pix.Hotcache().SourceRows)
	}
}
