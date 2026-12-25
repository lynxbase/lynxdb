package indexer

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func makeWide110ColParquetBytes(t testing.TB, rows int) []byte {
	t.Helper()

	type wideClickRow struct {
		Timestamp int64   `parquet:"timestamp,timestamp(nanosecond)"`
		URL       string  `parquet:"url,dict"`
		Referer   string  `parquet:"referer,dict"`
		Title     string  `parquet:"title,dict"`
		UserAgent string  `parquet:"user_agent,dict"`
		Region    string  `parquet:"region,dict"`
		C001      int64   `parquet:"c001"`
		C002      int64   `parquet:"c002"`
		C003      int64   `parquet:"c003"`
		C004      int64   `parquet:"c004"`
		C005      int64   `parquet:"c005"`
		C006      int64   `parquet:"c006"`
		C007      int64   `parquet:"c007"`
		C008      int64   `parquet:"c008"`
		C009      int64   `parquet:"c009"`
		C010      int64   `parquet:"c010"`
		C011      string  `parquet:"c011,dict"`
		C012      string  `parquet:"c012,dict"`
		C013      string  `parquet:"c013,dict"`
		C014      string  `parquet:"c014,dict"`
		C015      string  `parquet:"c015,dict"`
		C016      string  `parquet:"c016,dict"`
		C017      string  `parquet:"c017,dict"`
		C018      string  `parquet:"c018,dict"`
		C019      string  `parquet:"c019,dict"`
		C020      string  `parquet:"c020,dict"`
		C021      int64   `parquet:"c021"`
		C022      int64   `parquet:"c022"`
		C023      int64   `parquet:"c023"`
		C024      int64   `parquet:"c024"`
		C025      int64   `parquet:"c025"`
		C026      int64   `parquet:"c026"`
		C027      int64   `parquet:"c027"`
		C028      int64   `parquet:"c028"`
		C029      int64   `parquet:"c029"`
		C030      int64   `parquet:"c030"`
		C031      string  `parquet:"c031,dict"`
		C032      string  `parquet:"c032,dict"`
		C033      string  `parquet:"c033,dict"`
		C034      string  `parquet:"c034,dict"`
		C035      string  `parquet:"c035,dict"`
		C036      string  `parquet:"c036,dict"`
		C037      string  `parquet:"c037,dict"`
		C038      string  `parquet:"c038,dict"`
		C039      string  `parquet:"c039,dict"`
		C040      string  `parquet:"c040,dict"`
		C041      int64   `parquet:"c041"`
		C042      int64   `parquet:"c042"`
		C043      int64   `parquet:"c043"`
		C044      int64   `parquet:"c044"`
		C045      int64   `parquet:"c045"`
		C046      int64   `parquet:"c046"`
		C047      int64   `parquet:"c047"`
		C048      int64   `parquet:"c048"`
		C049      int64   `parquet:"c049"`
		C050      int64   `parquet:"c050"`
		C051      string  `parquet:"c051,dict"`
		C052      string  `parquet:"c052,dict"`
		C053      string  `parquet:"c053,dict"`
		C054      string  `parquet:"c054,dict"`
		C055      string  `parquet:"c055,dict"`
		C056      string  `parquet:"c056,dict"`
		C057      string  `parquet:"c057,dict"`
		C058      string  `parquet:"c058,dict"`
		C059      string  `parquet:"c059,dict"`
		C060      string  `parquet:"c060,dict"`
		C061      int64   `parquet:"c061"`
		C062      int64   `parquet:"c062"`
		C063      int64   `parquet:"c063"`
		C064      int64   `parquet:"c064"`
		C065      int64   `parquet:"c065"`
		C066      int64   `parquet:"c066"`
		C067      int64   `parquet:"c067"`
		C068      int64   `parquet:"c068"`
		C069      int64   `parquet:"c069"`
		C070      int64   `parquet:"c070"`
		C071      string  `parquet:"c071,dict"`
		C072      string  `parquet:"c072,dict"`
		C073      string  `parquet:"c073,dict"`
		C074      string  `parquet:"c074,dict"`
		C075      string  `parquet:"c075,dict"`
		C076      string  `parquet:"c076,dict"`
		C077      string  `parquet:"c077,dict"`
		C078      string  `parquet:"c078,dict"`
		C079      string  `parquet:"c079,dict"`
		C080      string  `parquet:"c080,dict"`
		C081      int64   `parquet:"c081"`
		C082      int64   `parquet:"c082"`
		C083      int64   `parquet:"c083"`
		C084      int64   `parquet:"c084"`
		C085      int64   `parquet:"c085"`
		C086      int64   `parquet:"c086"`
		C087      int64   `parquet:"c087"`
		C088      int64   `parquet:"c088"`
		C089      int64   `parquet:"c089"`
		C090      int64   `parquet:"c090"`
		C091      string  `parquet:"c091,dict"`
		C092      string  `parquet:"c092,dict"`
		C093      string  `parquet:"c093,dict"`
		C094      string  `parquet:"c094,dict"`
		C095      string  `parquet:"c095,dict"`
		C096      string  `parquet:"c096,dict"`
		C097      string  `parquet:"c097,dict"`
		C098      string  `parquet:"c098,dict"`
		C099      string  `parquet:"c099,dict"`
		C100      string  `parquet:"c100,dict"`
		C101      float64 `parquet:"c101"`
		C102      float64 `parquet:"c102"`
		C103      float64 `parquet:"c103"`
		C104      float64 `parquet:"c104"`
	}

	var buf bytes.Buffer
	pw := parquet.NewGenericWriter[wideClickRow](&buf, parquet.PageBufferSize(32<<10))
	batch := make([]wideClickRow, 0, rows)
	baseTS := int64(1_700_000_000) * 1e9
	for r := range rows {
		s := fmt.Sprintf("val-%04d", r%512)
		batch = append(batch, wideClickRow{
			Timestamp: baseTS + int64(r)*1e6,
			URL:       fmt.Sprintf("https://example.com/item/%04d", r%1024),
			Referer:   fmt.Sprintf("https://search.example/q=%04d", r%512),
			Title:     fmt.Sprintf("ClickBench Page Title %03d", r%256),
			UserAgent: "Mozilla/5.0 (Macintosh; ARM64)",
			Region:    "eu-north-1",
			C001:      int64(r), C002: int64(r * 2), C003: int64(r % 17),
			C011: s, C012: s, C031: s, C051: s, C071: s, C091: s, C100: s,
			C101: float64(r) * 0.25,
		})
	}
	if _, err := pw.Write(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes()
}

func TestWorkerBudgetScalesWithMaxMemoryAndWideParquet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		explicit int64
		maxMem   int64
		workers  int
		want     int64
	}{
		{explicit: 0, maxMem: 2 << 30, workers: 8, want: 256 << 20},
		{explicit: 0, maxMem: 4 << 30, workers: 8, want: 512 << 20},
		{explicit: 0, maxMem: 2 << 30, workers: 16, want: 128 << 20},
		{explicit: 0, maxMem: 256 << 20, workers: 16, want: DefaultWorkerBudgetBytes},
		{explicit: 0, maxMem: 32 << 20, workers: 4, want: 8 << 20},
		{explicit: 96 << 20, maxMem: 2 << 30, workers: 8, want: 96 << 20},
		{explicit: 96 << 20, maxMem: 64 << 20, workers: 8, want: 64 << 20},
	}
	for _, tc := range cases {
		if got := effectiveWorkerBudget(tc.explicit, tc.maxMem, tc.workers); got != tc.want {
			t.Fatalf("effectiveWorkerBudget(%d, %d, %d) = %d, want %d",
				tc.explicit, tc.maxMem, tc.workers, got, tc.want)
		}
	}

	// Verify newWorker with max_memory=2GiB and workers=8 receives a 256 MiB per-worker budget.
	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	reg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx-bucket",
		IndexPrefix:        "clickbench/",
		KeyPrefix:          "clickbench/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	w := newWorker(WorkerRuntimeOptions{
		Config: config.LakeIndexerConfig{
			Name: "clickbench_idx",
			Source: config.LakeSourceConfig{
				Bucket: "src-bucket",
				Prefix: "hits/",
			},
			SidecarStore: config.LakeSidecarStoreConfig{
				Type: "s3",
				S3:   &config.LakeS3SidecarStoreConfig{Bucket: "idx-bucket", Prefix: "clickbench/"},
			},
			Queue: config.LakeQueueConfig{
				Type: "sqs",
				SQS:  &config.LakeSQSQueueConfig{QueueURL: "https://sqs.us-east-1.amazonaws.com/1/q"},
			},
			Options: config.LakeIndexerOptionsConfig{
				Workers:   8,
				MaxMemory: config.ByteSize(2 << 30),
			},
		},
		SourceStore: srcStore,
		IndexStore:  idxStore,
		Registry:    reg,
		Metrics:     NewIndexerMetrics(nil),
	})
	if w.workerBudget != 256<<20 {
		t.Fatalf("w.workerBudget = %d, want %d (256 MiB)", w.workerBudget, 256<<20)
	}

	// Index a 110-column ClickBench-shaped Parquet file via IndexLake under 2 GiB / 8 workers.
	wideBytes := makeWide110ColParquetBytes(t, 2048)
	if _, err := srcStore.Put(ctx, "hits/clickbench_hits_1.parquet", bytes.NewReader(wideBytes), objstore.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	sum, err := IndexLake(ctx, IndexLakeConfig{
		SourceStore:      srcStore,
		IndexStore:       idxStore,
		SourceBucket:     "src-bucket",
		SourcePrefix:     "hits/",
		IndexBucket:      "idx-bucket",
		IndexPrefix:      "clickbench/",
		IndexKeyPrefix:   "clickbench/",
		Registry:         reg,
		Workers:          8,
		MaxMemory:        2 << 30,
		MaxOverheadRatio: 0.50,
	})
	if err != nil {
		t.Fatalf("IndexLake wide 110-col Parquet failed: %v", err)
	}
	if sum.FilesIndexed != 1 || sum.FilesFailed != 0 || reg.Epoch() != 1 {
		t.Fatalf("unexpected wide Parquet summary=%+v epoch=%d, want indexed=1 failed=0 epoch=1", sum, reg.Epoch())
	}
}

func TestBackfillReconcilesOrphanedSidecarsIntoManifest(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	pqBytes := makeOTelParquetBytes(t, 1, 512, true)

	// Simulate an ack_mode="sidecar" crash (SIGKILL before manifest flush):
	// 12 .lxidx sidecars exist on S3 while _lxidx_manifest/CURRENT is 404.
	orphanWriterReg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx-bucket",
		IndexPrefix:        "shadow/",
		KeyPrefix:          "shadow/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	const numOrphans = 12
	tasks := make([]Task, numOrphans)
	for i := range numOrphans {
		key := fmt.Sprintf("otel/part_%03d.parquet", i)
		meta, perr := srcStore.Put(ctx, key, bytes.NewReader(pqBytes), objstore.PutOptions{})
		if perr != nil {
			t.Fatal(perr)
		}
		tasks[i] = Task{
			SourceURI:  "s3://src-bucket/" + key,
			SourceSize: meta.Size,
			SourceETag: meta.ETag,
		}
		if _, berr := BuildSidecar(ctx, srcStore, idxStore, tasks[i], BuildOptions{
			Registry:         orphanWriterReg,
			MaxOverheadRatio: 0.50,
		}); berr != nil {
			t.Fatalf("BuildSidecar %d: %v", i, berr)
		}
		// Intentionally do NOT call orphanWriterReg.Publish or Flush!
	}

	// Before Backfill, a --lake query reader (FallbackHeadProbe: false) misses all 12 orphans.
	lakeReaderBefore, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:             idxStore,
		IndexBucket:       "idx-bucket",
		IndexPrefix:       "shadow/",
		KeyPrefix:         "shadow/",
		FallbackHeadProbe: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	foundBefore, err := lakeReaderBefore.Lookup(ctx, tasks)
	if err != nil || len(foundBefore) != 0 {
		t.Fatalf("before Backfill: found=%d err=%v, want 0", len(foundBefore), err)
	}

	// Construct post-restart Worker with ack_mode="sidecar" (FallbackHeadProbe: true)
	// and execute Backfill (SYSTEM BACKFILL LAKE INDEXER).
	workerReg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx-bucket",
		IndexPrefix:        "shadow/",
		KeyPrefix:          "shadow/",
		DeferManifestFlush: true,
		FallbackHeadProbe:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	faultSrc := objstore.NewFaultStore(srcStore)
	w := newWorker(WorkerRuntimeOptions{
		Config: config.LakeIndexerConfig{
			Name: "otel_sidecar_ack",
			Source: config.LakeSourceConfig{
				Bucket: "src-bucket",
				Prefix: "otel/",
			},
			SidecarStore: config.LakeSidecarStoreConfig{
				Type: "s3",
				S3:   &config.LakeS3SidecarStoreConfig{Bucket: "idx-bucket", Prefix: "shadow/"},
			},
			Queue: config.LakeQueueConfig{
				Type: "sqs",
				SQS:  &config.LakeSQSQueueConfig{QueueURL: "https://sqs.us-east-1.amazonaws.com/1/q"},
			},
			Options: config.LakeIndexerOptionsConfig{
				Workers: 4,
				AckMode: "sidecar",
			},
		},
		SourceStore: faultSrc,
		IndexStore:  idxStore,
		Registry:    workerReg,
		Metrics:     NewIndexerMetrics(nil),
	})

	sum, err := w.Backfill(ctx)
	if err != nil {
		t.Fatalf("Backfill: %v", err)
	}
	gets, _, _, _, _ := faultSrc.Counts()
	if sum.FilesSkippedExisting != numOrphans || sum.FilesIndexed != 0 || gets != 0 {
		t.Fatalf("Backfill summary=%+v sourceGets=%d, want skipped=%d indexed=0 sourceGets=0",
			sum, gets, numOrphans)
	}
	if workerReg.Epoch() != 1 {
		t.Fatalf("workerReg.Epoch() after Backfill = %d, want 1", workerReg.Epoch())
	}
	if st := w.RuntimeStatus(); st.LastManifestFlushAt == nil {
		t.Fatal("expected LastManifestFlushAt populated after Backfill manifest reconciliation")
	}

	// After Backfill, a fresh --lake query reader (FallbackHeadProbe: false)
	// resolves all 12 sidecars directly from _lxidx_manifest/CURRENT!
	lakeReaderAfter, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:             idxStore,
		IndexBucket:       "idx-bucket",
		IndexPrefix:       "shadow/",
		KeyPrefix:         "shadow/",
		FallbackHeadProbe: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	foundAfter, err := lakeReaderAfter.Lookup(ctx, tasks)
	if err != nil || len(foundAfter) != numOrphans {
		t.Fatalf("after Backfill: --lake reader found %d/%d sidecars (err=%v)", len(foundAfter), numOrphans, err)
	}
}

func TestWorkerAsyncManifestFlushCoalescesWithoutWorkerConvoy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	rawSrc := objstore.NewMemStore()
	rawIdx := objstore.NewMemStore()
	// Inject 10ms latency on _lxidx_manifest/CURRENT CAS updates so workers
	// complete subsequent files while a manifest flush is in flight on S3.
	faultIdx := objstore.NewFaultStore(rawIdx)
	faultIdx.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut && strings.HasSuffix(key, "/CURRENT") {
			return objstore.FaultAction{Delay: 10 * time.Millisecond}
		}

		return objstore.FaultAction{}
	})

	pqBytes := makeOTelParquetBytes(t, 1, 128, false)
	const totalFiles = 256
	const flushEvery = 64

	msgs := make([]SQSMessage, totalFiles)
	for i := range totalFiles {
		key := fmt.Sprintf("otel/file_%04d.parquet", i)
		meta, err := rawSrc.Put(ctx, key, bytes.NewReader(pqBytes), objstore.PutOptions{})
		if err != nil {
			t.Fatal(err)
		}
		msgs[i] = SQSMessage{
			MessageID:     fmt.Sprintf("m-%d", i),
			ReceiptHandle: fmt.Sprintf("rh-%d", i),
			ReceiveCount:  1,
			Body: fmt.Sprintf(`{"schema":"lynxdb.lake.object.v1","event":"object_created","source_uri":"s3://src-bucket/%s","size":%d,"etag":%q}`,
				key, meta.Size, meta.ETag),
		}
	}

	var batches [][]SQSMessage
	for off := 0; off < len(msgs); off += 10 {
		batches = append(batches, msgs[off:min(off+10, len(msgs))])
	}
	sqsMock := &gatedBatchSQSClient{batches: batches}
	wq, err := NewSQSWorkQueue(SQSWorkQueueOptions{
		Client:            sqsMock,
		QueueURL:          "https://sqs.us-east-1.amazonaws.com/1/convoy-test",
		SourceBucket:      "src-bucket",
		SourcePrefix:      "otel/",
		MaxInflight:       32,
		WaitTime:          time.Second,
		VisibilityTimeout: 30 * time.Second,
		HeartbeatInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}

	reg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              faultIdx,
		IndexBucket:        "idx-bucket",
		IndexPrefix:        "shadow/",
		KeyPrefix:          "shadow/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	w := newWorker(WorkerRuntimeOptions{
		Config: config.LakeIndexerConfig{
			Name: "convoy_free",
			Source: config.LakeSourceConfig{
				Bucket: "src-bucket",
				Prefix: "otel/",
			},
			SidecarStore: config.LakeSidecarStoreConfig{
				Type: "s3",
				S3:   &config.LakeS3SidecarStoreConfig{Bucket: "idx-bucket", Prefix: "shadow/"},
			},
			Queue: config.LakeQueueConfig{
				Type: "sqs",
				SQS:  &config.LakeSQSQueueConfig{QueueURL: "https://sqs.us-east-1.amazonaws.com/1/convoy-test"},
			},
			Options: config.LakeIndexerOptionsConfig{
				Workers:               16,
				AckMode:               "manifest",
				ManifestFlushEvery:    flushEvery,
				ManifestFlushInterval: config.Duration(30 * time.Second),
				MaxOverhead:           0.80,
			},
		},
		SourceStore: rawSrc,
		IndexStore:  faultIdx,
		Registry:    reg,
		Queue:       wq,
		Metrics:     NewIndexerMetrics(nil),
	})

	w.Start()

	// Wait for all 256 files to be indexed (with >= 64 threshold flushes running
	// asynchronously via flushTriggerCh, free of short-ticker noise under CI load),
	// then let Stop flush any final < 64 tail and settle remaining SQS acks.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if w.RuntimeStatus().FilesIndexed == totalFiles {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if err := w.Stop(5 * time.Second); err != nil {
		t.Fatalf("w.Stop: %v", err)
	}

	sqsMock.mu.Lock()
	settled := len(sqsMock.deleted)
	sqsMock.mu.Unlock()
	if settled != totalFiles {
		t.Fatalf("settled SQS messages = %d, want %d", settled, totalFiles)
	}
	epoch := reg.Epoch()
	if epoch < 1 || epoch > 6 {
		t.Fatalf("manifest epoch = %d for %d files with flush_every=%d, want in [1, 6] (convoy regression)",
			epoch, totalFiles, flushEvery)
	}
}
