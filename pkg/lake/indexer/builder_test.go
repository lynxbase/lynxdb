package indexer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type otelLogRow struct {
	Timestamp int64    `parquet:"timestamp,timestamp(nanosecond)"`
	Service   string   `parquet:"service,dict"`
	Severity  string   `parquet:"severity,dict"`
	Body      string   `parquet:"body"`
	Status    int64    `parquet:"status"`
	LatencyMS float64  `parquet:"latency_ms"`
	Host      *string  `parquet:"host,optional"`
	Tags      []string `parquet:"tags,list"`
}

func makeOTelParquetBytes(t testing.TB, rowGroups, rowsPerRG int, compress bool) []byte {
	t.Helper()
	var buf bytes.Buffer
	var opts []parquet.WriterOption
	if compress {
		opts = append(opts, parquet.Compression(&zstd.Codec{}))
	}
	opts = append(opts, parquet.PageBufferSize(64<<10))
	pw := parquet.NewGenericWriter[otelLogRow](&buf, opts...)

	services := []string{"checkout", "payments", "auth", "inventory", "shipping", "gateway"}
	severities := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	hosts := []string{"node-eu-01", "node-eu-02", "node-eu-03", "node-eu-04"}
	baseTime := int64(1_700_000_000) * 1e9
	rng := rand.New(rand.NewSource(42))

	const batchSize = 1024
	batch := make([]otelLogRow, 0, batchSize)
	globalRow := 0

	for rg := range rowGroups {
		for r := range rowsPerRG {
			var body string
			if rg == 1 && r == 123 {
				body = "fatal_unique_needle_err991 upstream_db_pool_exhausted region=eu-north-1"
			} else if r%23 == 0 {
				body = fmt.Sprintf("timeout upstream_db_pool_exhausted shard_%02d req=%06d region=eu-north-1", r%16, rng.Intn(50000))
			} else {
				body = fmt.Sprintf("handled http request path=/api/v1/orders/%03d status=200 region=eu-north-1 ok", r%256)
			}
			var hostPtr *string
			if globalRow%7 != 0 {
				h := hosts[globalRow%len(hosts)]
				hostPtr = &h
			}
			batch = append(batch, otelLogRow{
				Timestamp: baseTime + int64(globalRow)*1e6,
				Service:   services[globalRow%len(services)],
				Severity:  severities[globalRow%len(severities)],
				Body:      body,
				Status:    200 + int64(globalRow%5),
				LatencyMS: 1.5 + float64(globalRow%100)*0.25,
				Host:      hostPtr,
				Tags:      []string{"prod", services[globalRow%len(services)]},
			})
			globalRow++
			if len(batch) == batchSize {
				if _, err := pw.Write(batch); err != nil {
					t.Fatalf("parquet write: %v", err)
				}
				batch = batch[:0]
			}
		}
		if len(batch) > 0 {
			if _, err := pw.Write(batch); err != nil {
				t.Fatalf("parquet write: %v", err)
			}
			batch = batch[:0]
		}
		if err := pw.Flush(); err != nil {
			t.Fatalf("parquet flush rg %d: %v", rg, err)
		}
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("parquet close: %v", err)
	}

	return buf.Bytes()
}

type directBytesSource struct {
	id   part.PartID
	data []byte
}

func (s *directBytesSource) ID() part.PartID         { return s.id }
func (s *directBytesSource) Size() int64             { return int64(len(s.data)) }
func (s *directBytesSource) IOPolicy() part.IOPolicy { return part.LocalIOPolicy() }
func (s *directBytesSource) Close() error            { return nil }
func (s *directBytesSource) DirectData() []byte      { return s.data }
func (s *directBytesSource) DirectBlocks() []byte    { return nil }
func (s *directBytesSource) Advise(_, _ int)         {}
func (s *directBytesSource) PrefetchRanges(context.Context, []part.ByteRange) {
}
func (s *directBytesSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > int64(len(s.data)) {
		return part.SectionView{}, part.ErrCorrupt
	}

	return part.SectionView{Data: s.data[off : off+length]}, nil
}
func (s *directBytesSource) PinTail(_ context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	sz := int64(len(s.data))
	spec := hint.SpeculativeBytes
	if spec <= 0 || spec > sz {
		spec = sz
	}
	off := sz - spec

	return part.SectionView{Data: s.data[off:sz]}, off, sz, nil
}

func TestBuildSidecar_SinglePassAndQueryRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	pqBytes := makeOTelParquetBytes(t, 3, 20000, false) // 3 RowGroups x 20,000 rows = 60,000 rows (non-straddling!)
	srcMem := objstore.NewMemStore()
	idxMem := objstore.NewMemStore()

	meta, err := srcMem.Put(ctx, "otel/2026/part_000.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Reset fault counters by wrapping after seeding source.
	srcStore := objstore.NewFaultStore(srcMem)
	srcStore.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut || op == objstore.OpDelete {
			t.Errorf("source store mutated via %s on %s", op, key)
			return objstore.FaultAction{Err: objstore.ErrAccessDenied}
		}

		return objstore.FaultAction{}
	})

	task := Task{
		SourceURI:  "s3://source-lake/otel/2026/part_000.parquet",
		SourceSize: meta.Size,
		SourceETag: meta.ETag,
		IcebergMeta: &IcebergFileMeta{
			SnapshotID:     9001,
			SequenceNumber: 7,
			SchemaID:       2,
			FieldIDs:       map[string]int32{"timestamp": 1, "service": 2, "severity": 3, "body": 4},
		},
	}

	res, err := BuildSidecar(ctx, srcStore, idxMem, task, BuildOptions{
		IndexBucket:      "index-lake",
		IndexPrefix:      "shadow/",
		IndexKeyPrefix:   "shadow/",
		VBlockRows:       16384,
		MaxOverheadRatio: 0.15, // generous for small 60K-row synthetic file
	})
	if err != nil {
		t.Fatalf("BuildSidecar failed: %v", err)
	}
	if res.Raced412 {
		t.Fatal("expected Raced412=false on first build")
	}

	// Verify source bucket was read-only (0 PUTs, 0 DELETEs, 0 HEADs since size known).
	gets, puts, heads, _, dels := srcStore.Counts()
	if puts != 0 || dels != 0 || heads != 0 {
		t.Fatalf("unexpected source ops: puts=%d dels=%d heads=%d (gets=%d)", puts, dels, heads, gets)
	}
	if gets > 4 {
		t.Fatalf("expected single-pass streaming (<= 4 GETs for small file), got %d GETs", gets)
	}

	// Read emitted .lxidx and validate with lxidx.Open + Prune + WordLists + PageDir + parquetpage.Reader.
	key := SidecarObjectKey("shadow/", task, false)
	lxBytes, _, err := idxMem.Get(ctx, key, objstore.GetOptions{})
	if err != nil {
		t.Fatalf("get sidecar %s: %v", key, err)
	}
	if int64(len(lxBytes)) != res.Ref.SidecarSize {
		t.Fatalf("sidecar size mismatch: got %d want %d", len(lxBytes), res.Ref.SidecarSize)
	}

	ix, err := lxidx.Open(ctx, &directBytesSource{data: lxBytes}, lxidx.SourceBinding{
		URI:  task.SourceURI,
		Size: task.SourceSize,
		ETag: objstore.NormalizeETag(task.SourceETag),
	}, int64(res.Ref.HotcacheLen), nil)
	if err != nil {
		t.Fatalf("lxidx.Open failed: %v", err)
	}
	defer ix.Close()

	hot := ix.Hotcache()
	if hot.SourceRows != 60000 {
		t.Fatalf("SourceRows = %d, want 60000", hot.SourceRows)
	}
	if hot.NumRowGroups != 3 {
		t.Fatalf("NumRowGroups = %d, want 3", hot.NumRowGroups)
	}
	// Each 20,000-row RowGroup splits into 2 non-straddling vblocks (16384 + 3616) -> 6 vblocks total.
	if len(hot.VBlocks) != 6 {
		t.Fatalf("VBlocks = %d, want 6", len(hot.VBlocks))
	}
	for i, vb := range hot.VBlocks {
		wantRG := uint32(i / 2)
		if vb.RowGroupIdx != wantRG {
			t.Fatalf("vblock %d RowGroupIdx=%d want %d", i, vb.RowGroupIdx, wantRG)
		}
		if vb.MinTime <= 0 || vb.MaxTime < vb.MinTime {
			t.Fatalf("vblock %d invalid time range [%d, %d]", i, vb.MinTime, vb.MaxTime)
		}
	}

	// Prune for our unique needle in RowGroup 1 row 123 (vblock 2).
	bodyCol, ok := ix.ColumnID("body")
	if !ok {
		t.Fatal("missing body column in hotcache")
	}
	bodyDesc := hot.Columns[bodyCol]
	if bodyDesc.IcebergFieldID != 4 {
		t.Fatalf("body IcebergFieldID = %d, want 4", bodyDesc.IcebergFieldID)
	}

	probe := part.FilterProbe{Hashes: tokenfilter.AppendHashes(nil, []byte("fatal_unique_needle_err991"))}
	matched, err := ix.PruneBlocksInColumn(ctx, bodyCol, vec.KindString, probe, 1, 0, nil)
	if err != nil {
		t.Fatalf("PruneBlocksInColumn: %v", err)
	}
	if len(matched) != 1 || matched[0] != 2 {
		t.Fatalf("matched vblocks = %v, want [2]", matched)
	}

	var wi part.WordIndex
	hasWI, _, err := ix.WordDirInto(ctx, 2, bodyCol, &wi, nil)
	if err != nil || !hasWI {
		t.Fatalf("WordDirInto vblock 2: has=%v err=%v", hasWI, err)
	}
	wIdx, found := wi.Find([]byte("fatal_unique_needle_err991"))
	if !found {
		wIdx, found = wi.Find([]byte("err991"))
	}
	if !found {
		wIdx, found = wi.Find([]byte("fatal"))
	}
	if !found {
		t.Fatal("expected needle token in WordIndex")
	}
	localRows, err := ix.WordLists(ctx, 2, bodyCol, &wi, wIdx, nil)
	if err != nil || len(localRows) != 1 || localRows[0] != 123 {
		t.Fatalf("WordLists = %v (err=%v), want [123]", localRows, err)
	}

	// Resolve pages via synthesized PageDir and decode row 123 with parquetpage.Reader!
	spans, _, err := ix.ResolvePagesInto(2, localRows, []uint32{bodyDesc.LeafColIdx}, nil, nil)
	if err != nil || len(spans) != 1 {
		t.Fatalf("ResolvePagesInto: spans=%d err=%v", len(spans), err)
	}
	fileMeta, _, _, err := readParquetFooter(ctx, srcMem, "otel/2026/part_000.parquet", meta.Size, meta.ETag, nil, func(_ context.Context, op func() error) error { return op() })
	if err != nil {
		t.Fatal(err)
	}
	pqSchema, err := parquetpage.SchemaFromFileMetaData(fileMeta, false)
	if err != nil {
		t.Fatal(err)
	}
	pqReader := parquetpage.NewReader(&directBytesSource{data: pqBytes}, pqSchema, parquetpage.DecodeOptions{})
	defer pqReader.Close()

	outCol := &vec.Column{Kind: vec.KindString}
	if _, err := pqReader.DecodeColumns(ctx, spans, []uint32{123}, []*vec.Column{outCol}); err != nil {
		t.Fatalf("DecodeColumns: %v", err)
	}
	gotBody := string(outCol.Bytes(0))
	if !strings.Contains(gotBody, "fatal_unique_needle_err991") {
		t.Fatalf("decoded row body = %q, want needle", gotBody)
	}

	// Test Puffin container mode on the exact same source file.
	pRes, err := BuildSidecar(ctx, srcStore, idxMem, task, BuildOptions{
		IndexBucket:      "index-lake",
		IndexPrefix:      "shadow/",
		IndexKeyPrefix:   "shadow/",
		VBlockRows:       16384,
		MaxOverheadRatio: 0.15,
		Puffin:           true,
	})
	if err != nil {
		t.Fatalf("BuildSidecar Puffin failed: %v", err)
	}
	if !pRes.Ref.IsPuffin || pRes.Ref.PuffinOffset != 4 || pRes.Ref.PuffinLength <= 0 {
		t.Fatalf("invalid puffin ref: %+v", pRes.Ref)
	}
	pKey := SidecarObjectKey("shadow/", task, true)
	pBytes, _, err := idxMem.Get(ctx, pKey, objstore.GetOptions{})
	if err != nil {
		t.Fatalf("get puffin %s: %v", pKey, err)
	}
	pMeta, err := lxidx.ParsePuffinFooter(pBytes)
	if err != nil {
		t.Fatalf("ParsePuffinFooter: %v", err)
	}
	if len(pMeta.Blobs) != 1 || pMeta.Blobs[0].SnapshotID != 9001 || pMeta.Blobs[0].SequenceNumber != 7 {
		t.Fatalf("unexpected puffin metadata: %+v", pMeta)
	}
	pix, err := lxidx.OpenPuffin(ctx, &directBytesSource{data: pBytes}, lxidx.SourceBinding{
		URI:  task.SourceURI,
		Size: task.SourceSize,
		ETag: objstore.NormalizeETag(task.SourceETag),
	}, nil)
	if err != nil {
		t.Fatalf("OpenPuffin failed: %v", err)
	}
	defer pix.Close()
	if pix.Hotcache().SourceRows != 60000 {
		t.Fatalf("Puffin SourceRows = %d, want 60000", pix.Hotcache().SourceRows)
	}
}

func TestBuildSidecar_MemoryBudgetEnforcementAndNoGoroutineLeaks(t *testing.T) {
	// Generate a multi-RowGroup OTel Parquet file (~32 MiB uncompressed in -short,
	// >= 256 MiB when running full suite) to verify 48 MiB budget passes cleanly
	// and tight 4 MiB budget fails deterministically with *mem.LimitError.
	ctx := context.Background()

	type bigRow struct {
		Timestamp int64   `parquet:"timestamp,timestamp(nanosecond)"`
		Service   string  `parquet:"service,dict"`
		Severity  string  `parquet:"severity,dict"`
		Body      string  `parquet:"body"`
		Status    int64   `parquet:"status"`
		LatencyMS float64 `parquet:"latency_ms"`
	}

	targetBytes := int64(36 << 20) // fast 36 MiB multi-RowGroup file by default
	if !testing.Short() {
		targetBytes = 256 << 20 // full 256 MiB multi-RowGroup OTel Parquet gate
	}

	var buf bytes.Buffer
	buf.Grow(int(targetBytes) + (4 << 20))
	pw := parquet.NewGenericWriter[bigRow](&buf, parquet.PageBufferSize(128<<10))
	services := []string{"checkout", "payments", "auth", "inventory"}
	severities := []string{"INFO", "WARN", "ERROR"}
	pad := strings.Repeat("telemetry_payload_segment_", 28) // ~730 bytes/row
	baseTime := int64(1_700_000_000) * 1e9
	batch := make([]bigRow, 2048)
	rowNum := 0
	for int64(buf.Len()) < targetBytes {
		for range 16 {
			for i := range batch {
				batch[i] = bigRow{
					Timestamp: baseTime + int64(rowNum)*1e6,
					Service:   services[rowNum%len(services)],
					Severity:  severities[rowNum%len(severities)],
					Body:      fmt.Sprintf("req=%06d svc=%s %s", rowNum%4096, services[rowNum%len(services)], pad),
					Status:    200 + int64(rowNum%5),
					LatencyMS: float64(rowNum%100) * 0.5,
				}
				rowNum++
			}
			if _, err := pw.Write(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := pw.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	pqBytes := buf.Bytes()

	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	meta, err := srcStore.Put(ctx, "otel/large.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	task := Task{
		SourceURI:  "s3://otel-bucket/otel/large.parquet",
		SourceSize: meta.Size,
		SourceETag: meta.ETag,
	}

	// 1. 48 MiB per-worker budget MUST succeed with zero LimitError.
	okCtx, okCancel := context.WithCancel(ctx)
	defer okCancel()
	okBudget := mem.NewBudget(48<<20, okCancel)
	res, err := BuildSidecar(okCtx, srcStore, idxStore, task, BuildOptions{
		IndexBucket:      "idx-bucket",
		IndexPrefix:      "idx/",
		IndexKeyPrefix:   "idx/",
		Budget:           okBudget,
		MaxOverheadRatio: 0.055,
	})
	if err != nil {
		t.Fatalf("BuildSidecar with 48 MiB budget failed: %v (peak=%d)", err, okBudget.Peak())
	}
	if okBudget.Used() != 0 {
		t.Fatalf("budget leaked %d bytes after successful build", okBudget.Used())
	}
	if res.PeakBudgetBytes > 48<<20 {
		t.Fatalf("peak budget %d exceeded 48 MiB", res.PeakBudgetBytes)
	}
	if res.Stats.OverheadRatio > 0.055 {
		t.Fatalf("overhead ratio %.4f exceeded 0.055 cap", res.Stats.OverheadRatio)
	}

	// 2. Tight 4 MiB budget MUST fail deterministically with *mem.LimitError and zero goroutine leaks.
	runtime.GC()
	beforeGoroutines := runtime.NumGoroutine()

	tightCtx, tightCancel := context.WithCancel(ctx)
	defer tightCancel()
	tightBudget := mem.NewBudget(4<<20, tightCancel)
	_, err = BuildSidecar(tightCtx, srcStore, idxStore, task, BuildOptions{
		IndexBucket:    "idx-bucket",
		IndexPrefix:    "idx/",
		IndexKeyPrefix: "idx/",
		Budget:         tightBudget,
	})
	var limErr *mem.LimitError
	if !errors.As(err, &limErr) {
		t.Fatalf("expected *mem.LimitError under 4 MiB budget, got %v", err)
	}
	if tightBudget.Used() != 0 {
		t.Fatalf("budget leaked %d bytes after LimitError", tightBudget.Used())
	}

	// Allow any transient background goroutines to settle and assert zero leak.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= beforeGoroutines+2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > beforeGoroutines+2 {
		t.Fatalf("goroutine leak detected: before=%d after=%d", beforeGoroutines, after)
	}
}

func TestBuildSidecar_ConcurrentRace8Workers412Idempotency(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	pqBytes := makeOTelParquetBytes(t, 2, 4096, true)
	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()

	meta, err := srcStore.Put(ctx, "race/part.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	task := Task{
		SourceURI:  "s3://source/race/part.parquet",
		SourceSize: meta.Size,
		SourceETag: meta.ETag,
	}

	const numWorkers = 8
	startCh := make(chan struct{})
	var (
		wg        sync.WaitGroup
		okCount   atomic.Int32
		raceCount atomic.Int32
		errMu     sync.Mutex
		errs      []error
	)

	wg.Add(numWorkers)
	for range numWorkers {
		go func() {
			defer wg.Done()
			<-startCh
			res, berr := BuildSidecar(ctx, srcStore, idxStore, task, BuildOptions{
				IndexBucket:      "index",
				IndexPrefix:      "shadow/",
				IndexKeyPrefix:   "shadow/",
				MaxOverheadRatio: 0.25,
			})
			if berr != nil {
				errMu.Lock()
				errs = append(errs, berr)
				errMu.Unlock()

				return
			}
			if res.Raced412 {
				raceCount.Add(1)
			} else {
				okCount.Add(1)
			}
		}()
	}
	close(startCh)
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("unexpected worker errors: %v", errs)
	}
	if okCount.Load() != 1 || raceCount.Load() != numWorkers-1 {
		t.Fatalf("expected 1 200 OK and %d 412 raced, got ok=%d raced=%d",
			numWorkers-1, okCount.Load(), raceCount.Load())
	}

	// Published .lxidx must pass full CRC32C and lxidx.Open validation.
	key := SidecarObjectKey("shadow/", task, false)
	raw, _, err := idxStore.Get(ctx, key, objstore.GetOptions{})
	if err != nil {
		t.Fatalf("read published sidecar: %v", err)
	}
	ix, err := lxidx.Open(ctx, &directBytesSource{data: raw}, lxidx.SourceBinding{
		URI:  task.SourceURI,
		Size: task.SourceSize,
		ETag: objstore.NormalizeETag(task.SourceETag),
	}, 0, nil)
	if err != nil {
		t.Fatalf("lxidx.Open validation failed: %v", err)
	}
	_ = ix.Close()
}

func TestIndexLake_503SlowDownAndMidStreamResetRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	pqBytes := makeOTelParquetBytes(t, 2, 4096, true)
	srcMem := objstore.NewMemStore()
	idxMem := objstore.NewMemStore()

	for i := range 4 {
		key := fmt.Sprintf("logs/part_%02d.parquet", i)
		if _, err := srcMem.Put(ctx, key, bytes.NewReader(pqBytes), objstore.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	srcFault := objstore.NewFaultStore(srcMem)
	idxFault := objstore.NewFaultStore(idxMem)

	var srcInjected atomic.Int32
	srcFault.SetHook(func(op objstore.Op, _ string, seq int64) objstore.FaultAction {
		if op == objstore.OpGetRange && seq%5 == 1 && srcInjected.Add(1) <= 4 {
			if seq%2 == 0 {
				return objstore.FaultAction{Err: objstore.ErrThrottled}
			}

			return objstore.FaultAction{Err: io.ErrUnexpectedEOF}
		}

		return objstore.FaultAction{}
	})

	var putInjected atomic.Int32
	idxFault.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut && putInjected.Add(1) <= 3 {
			return objstore.FaultAction{Err: objstore.ErrThrottled}
		}

		return objstore.FaultAction{}
	})

	sum, err := IndexLake(ctx, IndexLakeConfig{
		SourceStore:      srcFault,
		IndexStore:       idxFault,
		SourceBucket:     "src-bucket",
		SourcePrefix:     "logs/",
		IndexBucket:      "idx-bucket",
		IndexPrefix:      "shadow/",
		IndexKeyPrefix:   "shadow/",
		Workers:          4,
		MaxOverheadRatio: 0.25,
		RetryMaxAttempts: 8,
		RetryBaseBackoff: time.Millisecond,
		RetryMaxBackoff:  10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("IndexLake failed under injected 503/resets: %v", err)
	}
	if sum.FilesScanned != 4 || sum.FilesIndexed != 4 || sum.FilesFailed != 0 {
		t.Fatalf("unexpected summary after fault recovery: %+v", sum)
	}
	if srcInjected.Load() == 0 || putInjected.Load() == 0 {
		t.Fatalf("faults were not exercised: src=%d put=%d", srcInjected.Load(), putInjected.Load())
	}

	// Second run must skip all 4 files via Sidecar Manifest with 0 PUTs!
	_, putsBefore, _, _, _ := idxFault.Counts()
	idxFault.SetHook(nil)
	srcFault.SetHook(nil)

	sum2, err := IndexLake(ctx, IndexLakeConfig{
		SourceStore:      srcFault,
		IndexStore:       idxFault,
		SourceBucket:     "src-bucket",
		SourcePrefix:     "logs/",
		IndexBucket:      "idx-bucket",
		IndexPrefix:      "shadow/",
		IndexKeyPrefix:   "shadow/",
		Workers:          4,
		MaxOverheadRatio: 0.25,
	})
	if err != nil {
		t.Fatalf("second IndexLake run failed: %v", err)
	}
	_, putsAfter, _, _, _ := idxFault.Counts()
	if sum2.FilesSkippedExisting != 4 || sum2.FilesIndexed != 0 || putsAfter != putsBefore {
		t.Fatalf("expected 4 skipped and 0 new PUTs, got summary=%+v putsDelta=%d", sum2, putsAfter-putsBefore)
	}
}

func TestShadowPrefixRegistry_10KManifestLookupAndETagDrift(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	const numEntries = 10000
	memStore := objstore.NewMemStore()
	writerReg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              memStore,
		IndexBucket:        "idx-bucket",
		IndexPrefix:        "lake/",
		KeyPrefix:          "lake/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	tasks := make([]Task, numEntries)
	refs := make([]SidecarRef, numEntries)
	for i := range numEntries {
		tasks[i] = Task{
			SourceURI:  fmt.Sprintf("s3://otel-lake/year=2026/month=12/part_%06d.parquet", i),
			SourceSize: 300<<20 + int64(i)*1024,
			SourceETag: fmt.Sprintf("a1b2c3d4e5f6%08x-4", i),
		}
		refs[i] = SidecarRef{
			SidecarURI:  writerReg.SidecarURI(tasks[i], false),
			SidecarSize: 12<<20 + int64(i),
			HotcacheLen: 64<<10 + uint32(i),
			SourceETag:  tasks[i].SourceETag,
		}
	}

	if err := writerReg.PublishBatch(ctx, tasks, refs); err != nil {
		t.Fatalf("PublishBatch 10K failed: %v", err)
	}

	// Verify compressed Zstd manifest blob is compact (~180-350 KiB for 10,000 entries).
	var manifestBytes int64
	if err := memStore.List(ctx, "lake/v1/_lxidx_manifest/", func(m objstore.ObjectMeta) error {
		if strings.HasSuffix(m.Key, ".bin") {
			manifestBytes = m.Size
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if manifestBytes == 0 || manifestBytes > 512<<10 {
		t.Fatalf("10K Zstd manifest size = %d bytes, expected compact <= 512 KiB", manifestBytes)
	}

	// Cold reader wrapped in FaultStore to verify exact GET/HEAD counts.
	counted := objstore.NewFaultStore(memStore)
	readerReg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:       counted,
		IndexBucket: "idx-bucket",
		IndexPrefix: "lake/",
		KeyPrefix:   "lake/",
		ManifestTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Concurrent lookup from 16 goroutines on cold cache MUST still issue <= 2 GETs and 0 HEADs.
	var wg sync.WaitGroup
	wg.Add(16)
	for g := range 16 {
		go func(id int) {
			defer wg.Done()
			found, lerr := readerReg.Lookup(ctx, tasks)
			if lerr != nil {
				t.Errorf("goroutine %d Lookup: %v", id, lerr)
				return
			}
			if len(found) != numEntries {
				t.Errorf("goroutine %d Lookup found %d, want %d", id, len(found), numEntries)
			}
		}(g)
	}
	wg.Wait()

	gets, puts, heads, lists, dels := counted.Counts()
	if gets > 2 {
		t.Fatalf("expected <= 2 GETs (CURRENT + Zstd manifest), got %d", gets)
	}
	if heads != 0 || puts != 0 || lists != 0 || dels != 0 {
		t.Fatalf("expected 0 HEAD/PUT/LIST/DELETE on Lookup, got heads=%d puts=%d lists=%d dels=%d",
			heads, puts, lists, dels)
	}

	// Verify exact hotcache_len hint and SidecarURI reconstruction.
	found, err := readerReg.Lookup(ctx, tasks[:5])
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		got, ok := found[tasks[i].SourceURI]
		if !ok {
			t.Fatalf("missing task %d in lookup", i)
		}
		if got.HotcacheLen != refs[i].HotcacheLen || got.SidecarSize != refs[i].SidecarSize || got.SidecarURI != refs[i].SidecarURI {
			t.Fatalf("task %d ref mismatch: got %+v want %+v", i, got, refs[i])
		}
	}

	// Overwritten ETag drift and size drift must be detected immediately with 0 extra S3 calls.
	driftedETag := tasks[42]
	driftedETag.SourceETag = "ffffffffffff9999-4"
	driftedSize := tasks[99]
	driftedSize.SourceSize++

	driftFound, err := readerReg.Lookup(ctx, []Task{driftedETag, driftedSize, tasks[100]})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := driftFound[driftedETag.SourceURI]; ok {
		t.Fatal("failed to detect overwritten ETag drift")
	}
	if _, ok := driftFound[driftedSize.SourceURI]; ok {
		t.Fatal("failed to detect source size drift")
	}
	if _, ok := driftFound[tasks[100].SourceURI]; !ok {
		t.Fatal("unchanged entry should still match")
	}
	getsAfter, _, headsAfter, _, _ := counted.Counts()
	if getsAfter != gets || headsAfter != 0 {
		t.Fatalf("cached drift check issued extra requests: gets=%d->%d heads=%d", gets, getsAfter, headsAfter)
	}
}

func TestS3PrefixScannerAndDryRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	pqBytes := makeOTelParquetBytes(t, 1, 100, true)

	// Seed parquet files plus non-parquet / hidden files that must be ignored.
	for _, item := range []struct {
		key  string
		body []byte
	}{
		{"data/a.parquet", pqBytes},
		{"data/sub/b.PARQUET", pqBytes},
		{"data/_SUCCESS", []byte("ok")},
		{"data/.hidden.parquet", pqBytes},
		{"data/empty.parquet", nil},
		{"data/readme.txt", []byte("ignore")},
	} {
		if _, err := srcStore.Put(ctx, item.key, bytes.NewReader(item.body), objstore.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	sum, err := IndexLake(ctx, IndexLakeConfig{
		SourceStore:    srcStore,
		IndexStore:     idxStore,
		SourceBucket:   "lake",
		SourcePrefix:   "data/",
		IndexBucket:    "idx",
		IndexPrefix:    "pfx/",
		IndexKeyPrefix: "pfx/",
		DryRun:         true,
	})
	if err != nil {
		t.Fatalf("DryRun failed: %v", err)
	}
	if sum.FilesScanned != 2 || sum.FilesIndexed != 2 || sum.S3Puts != 0 {
		t.Fatalf("unexpected DryRun summary: %+v", sum)
	}
}

func TestCanonicalURIAndDeterministicSharding(t *testing.T) {
	t.Parallel()
	got := CanonicalURI("S3://My-Bucket//a///b/part_001.parquet")
	if got != "s3://My-Bucket/a/b/part_001.parquet" {
		t.Fatalf("CanonicalURI = %q", got)
	}
	if s := SanitizeETag(`W/"ABCD-12_34!56"`); s != "abcd-123456" {
		t.Fatalf("SanitizeETag = %q", s)
	}

	// Verify 4-hex shard prefix distributes keys cleanly across hex space.
	shards := make(map[string]struct{}, 1000)
	for i := range 1000 {
		uri := fmt.Sprintf("s3://bucket/otel/part_%05d.parquet", i)
		shard4, _, shaHex, _ := SourceURIHashes(uri)
		if len(shard4) != 4 || len(shaHex) != 64 {
			t.Fatalf("unexpected hash lengths: shard4=%q sha=%d", shard4, len(shaHex))
		}
		shards[shard4] = struct{}{}
	}
	if len(shards) < 950 {
		t.Fatalf("poor shard distribution: only %d distinct 4-hex shards across 1000 keys", len(shards))
	}
}

// TestS3MockServer_MultipartAbortAnd412 exercises s3.Client directly against a
// mock HTTP S3 server verifying If-None-Match: * on PutObject and
// CompleteMultipartUpload plus AbortMultipartUpload after injected 503/resets.
func TestS3MockServer_MultipartAbortAnd412(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var (
		mu             sync.Mutex
		objects        = make(map[string][]byte)
		uploads        = make(map[string]map[int][]byte)
		abortedUploads atomic.Int32
		failNextPart   atomic.Int32
	)
	failNextPart.Store(1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		q := r.URL.Query()

		switch r.Method {
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			rng := r.Header.Get("Range")
			if strings.HasPrefix(rng, "bytes=") {
				parts := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
				start, _ := strconv.Atoi(parts[0])
				end, _ := strconv.Atoi(parts[1])
				if end >= len(data) {
					end = len(data) - 1
				}
				slice := data[start : end+1]
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
				w.Header().Set("ETag", `"mock-etag-1"`)
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(slice)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("ETag", `"mock-etag-1"`)
			_, _ = w.Write(data)

		case http.MethodPost:
			if q.Has("uploads") {
				id := fmt.Sprintf("up-%d", time.Now().UnixNano())
				mu.Lock()
				uploads[id] = make(map[int][]byte)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, id)
				return
			}
			if uid := q.Get("uploadId"); uid != "" {
				mu.Lock()
				_, exists := objects[key]
				if r.Header.Get("If-None-Match") == "*" && exists {
					mu.Unlock()
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				partMap := uploads[uid]
				var merged bytes.Buffer
				for p := 1; p <= len(partMap); p++ {
					merged.Write(partMap[p])
				}
				objects[key] = merged.Bytes()
				delete(uploads, uid)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				_, _ = fmt.Fprintf(w, `<CompleteMultipartUploadResult><ETag>"mp-etag"</ETag></CompleteMultipartUploadResult>`)
				return
			}

		case http.MethodPut:
			if uid := q.Get("uploadId"); uid != "" {
				if failNextPart.Add(-1) >= 0 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				pn, _ := strconv.Atoi(q.Get("partNumber"))
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				if uploads[uid] != nil {
					uploads[uid][pn] = body
				}
				mu.Unlock()
				w.Header().Set("ETag", fmt.Sprintf(`"part-%d"`, pn))
				w.WriteHeader(http.StatusOK)
				return
			}
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			_, exists := objects[key]
			if r.Header.Get("If-None-Match") == "*" && exists {
				mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			objects[key] = body
			mu.Unlock()
			w.Header().Set("ETag", `"put-etag"`)
			w.WriteHeader(http.StatusOK)

		case http.MethodDelete:
			if uid := q.Get("uploadId"); uid != "" {
				abortedUploads.Add(1)
				mu.Lock()
				delete(uploads, uid)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	pqBytes := makeOTelParquetBytes(t, 2, 4096, true)
	mu.Lock()
	objects["src/part.parquet"] = pqBytes
	mu.Unlock()

	client, err := s3.New(ctx, s3.Config{
		Bucket:             "test-bucket",
		Endpoint:           srv.URL,
		Region:             "eu-north-1",
		ForcePathStyle:     true,
		Anonymous:          true,
		AllowAnonymous:     true,
		SinglePutMaxBytes:  4 << 10, // force multipart path on our test .lxidx!
		MultipartPartBytes: 4 << 10,
		MultipartWorkers:   2,
		MaxAttempts:        1, // let part 503 abort multipart so IndexLake retry re-runs it cleanly
		BaseBackoff:        time.Millisecond,
		MaxBackoff:         5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("s3.New: %v", err)
	}
	defer client.Close()

	task := Task{
		SourceURI:  "s3://test-bucket/src/part.parquet",
		SourceSize: int64(len(pqBytes)),
		SourceETag: "mock-etag-1",
	}

	sum, err := IndexLake(ctx, IndexLakeConfig{
		SourceStore:      client,
		IndexStore:       client,
		Queue:            NewSliceWorkQueue([]Task{task}, nil),
		IndexBucket:      "test-bucket",
		IndexPrefix:      "idx/",
		IndexKeyPrefix:   "idx/",
		Workers:          1,
		MaxOverheadRatio: 0.25,
		RetryMaxAttempts: 5,
		RetryBaseBackoff: time.Millisecond,
		RetryMaxBackoff:  5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("IndexLake over mock S3 failed: %v", err)
	}
	if sum.FilesIndexed != 1 || sum.FilesFailed != 0 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	if abortedUploads.Load() < 1 {
		t.Fatalf("expected aborted incomplete multipart upload after 503, got %d", abortedUploads.Load())
	}

	// Verify second BuildSidecar gets 412 Precondition Failed on CompleteMultipartUpload treated as success.
	res2, err := BuildSidecar(ctx, client, client, task, BuildOptions{
		IndexBucket:      "test-bucket",
		IndexPrefix:      "idx/",
		IndexKeyPrefix:   "idx/",
		MaxOverheadRatio: 0.25,
	})
	if err != nil {
		t.Fatalf("second BuildSidecar (412 idempotency) failed: %v", err)
	}
	if !res2.Raced412 {
		t.Fatal("expected Raced412=true on duplicate multipart upload")
	}
}

func TestBuildSidecarTailBufferReuseSingleGetSeekAndBudgetAccounting(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 1. Small Parquet file (<= 128 KiB): BuildSidecar must issue exactly 1 S3 GET
	// (0 extra GetRange calls during streaming) and release 100% of mem.Budget.
	smallBytes := makeOTelParquetBytes(t, 1, 800, false)
	if len(smallBytes) > speculativeParquetFooterBytes {
		t.Fatalf("smallBytes = %d, want <= %d", len(smallBytes), speculativeParquetFooterBytes)
	}
	rawSrc := objstore.NewMemStore()
	smallMeta, err := rawSrc.Put(ctx, "otel/small.parquet", bytes.NewReader(smallBytes), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	faultSrc := objstore.NewFaultStore(rawSrc)
	idxMem := objstore.NewMemStore()

	budget := mem.NewBudget(16<<20, nil)
	smallTask := Task{
		SourceURI:  "s3://lake/otel/small.parquet",
		SourceSize: smallMeta.Size,
		SourceETag: smallMeta.ETag,
	}
	res, err := BuildSidecar(ctx, faultSrc, idxMem, smallTask, BuildOptions{
		IndexBucket:      "idx",
		IndexPrefix:      "shadow/",
		IndexKeyPrefix:   "shadow/",
		Budget:           budget,
		MaxOverheadRatio: 0.50,
	})
	if err != nil {
		t.Fatalf("BuildSidecar small: %v", err)
	}
	if res.Stats.VBlocks != 1 || budget.Used() != 0 {
		t.Fatalf("small stats=%+v budget.Used=%d, want 1 VBlock and 0 leaked bytes", res.Stats, budget.Used())
	}
	gets, _, heads, _, _ := faultSrc.Counts()
	if gets != 1 || heads != 0 {
		t.Fatalf("small file S3 requests: gets=%d heads=%d, want gets=1 heads=0", gets, heads)
	}

	// Verify IfMatchETag mismatch returns 412 ErrPreconditionFailed and leaks 0 budget.
	staleTask := smallTask
	staleTask.SourceETag = "stale-etag"
	if _, err := BuildSidecar(ctx, faultSrc, idxMem, staleTask, BuildOptions{
		IndexBucket:    "idx",
		IndexPrefix:    "shadow/",
		IndexKeyPrefix: "shadow/",
		Budget:         budget,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("stale ETag err = %v, want ErrPreconditionFailed", err)
	}
	if budget.Used() != 0 {
		t.Fatalf("budget.Used after 412 = %d, want 0", budget.Used())
	}

	// 2. Multi-chunk Parquet file (> 128 KiB): verify remote GetRange never
	// re-fetches [tailOff, size), and verify SeekTo + straddling Read across
	// [0, tailOff) and [tailOff, size).
	largeBytes := makeOTelParquetBytes(t, 2, 2500, false)
	if len(largeBytes) <= 2*speculativeParquetFooterBytes {
		t.Fatalf("largeBytes = %d, want > %d", len(largeBytes), 2*speculativeParquetFooterBytes)
	}
	largeMeta, err := rawSrc.Put(ctx, "otel/large.parquet", bytes.NewReader(largeBytes), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tailOff := largeMeta.Size - speculativeParquetFooterBytes

	var (
		rangeMu     sync.Mutex
		nonTailEnds []int64
	)
	largeFault := objstore.NewFaultStore(rawSrc)
	largeFault.SetHook(func(op objstore.Op, key string, length int64) objstore.FaultAction {
		if op == objstore.OpGetRange && key == "otel/large.parquet" && length != speculativeParquetFooterBytes {
			rangeMu.Lock()
			nonTailEnds = append(nonTailEnds, length)
			rangeMu.Unlock()
		}

		return objstore.FaultAction{}
	})

	largeTask := Task{
		SourceURI:  "s3://lake/otel/large.parquet",
		SourceSize: largeMeta.Size,
		SourceETag: largeMeta.ETag,
	}
	if _, err := BuildSidecar(ctx, largeFault, idxMem, largeTask, BuildOptions{
		IndexBucket:      "idx",
		IndexPrefix:      "shadow/",
		IndexKeyPrefix:   "shadow/",
		ReadAheadBytes:   64 << 10,
		Budget:           budget,
		MaxOverheadRatio: 0.50,
	}); err != nil {
		t.Fatalf("BuildSidecar large: %v", err)
	}
	if budget.Used() != 0 {
		t.Fatalf("budget.Used after large BuildSidecar = %d, want 0", budget.Used())
	}
	rangeMu.Lock()
	var totalRemoteStreamed int64
	for _, n := range nonTailEnds {
		totalRemoteStreamed += n
	}
	rangeMu.Unlock()
	if totalRemoteStreamed > tailOff {
		t.Fatalf("remote streamed bytes = %d, exceeded tailOff = %d (re-fetched tail bytes)", totalRemoteStreamed, tailOff)
	}

	// Direct SeekTo + straddling Read verification across tailOff.
	noRetry := func(_ context.Context, op func() error) error { return op() }
	_, _, _, tail, err := readParquetFooterWithTail(ctx, rawSrc, "otel/large.parquet", largeMeta.Size, largeMeta.ETag, budget, noRetry)
	if err != nil {
		t.Fatalf("readParquetFooterWithTail: %v", err)
	}
	ra, err := newReadAheadReader(ctx, rawSrc, "otel/large.parquet", largeMeta.Size, largeMeta.ETag, 32<<10, budget, noRetry, tail)
	if err != nil {
		t.Fatalf("newReadAheadReader: %v", err)
	}

	// Straddle [tailOff-500, tailOff+700), seek into tail, then seek back to prefix!
	for _, span := range [][2]int64{
		{tailOff - 500, 1200},
		{tailOff + 1024, 2048},
		{128, 4096},
		{tailOff - 64, 256},
	} {
		off, length := span[0], span[1]
		ra.SeekTo(off)
		got := make([]byte, length)
		if _, err := io.ReadFull(ra, got); err != nil {
			ra.Close()
			t.Fatalf("ReadFull([%d,%d)): %v", off, off+length, err)
		}
		if !bytes.Equal(got, largeBytes[off:off+length]) {
			ra.Close()
			t.Fatalf("mismatch reading [%d,%d)", off, off+length)
		}
	}
	ra.Close()
	if budget.Used() != 0 {
		t.Fatalf("budget.Used after ra.Close = %d, want 0", budget.Used())
	}
}
