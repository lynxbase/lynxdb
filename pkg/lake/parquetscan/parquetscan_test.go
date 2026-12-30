package parquetscan_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetscan"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// countingStore wraps an objstore.Store and counts every range/tail GET and byte transferred.
type countingStore struct {
	objstore.Store
	gets       atomic.Int64
	bytes      atomic.Int64
	tailGets   atomic.Int64
	dataGets   atomic.Int64
	dataBytes  atomic.Int64
	rangeCalls atomic.Int64
}

func newCountingStore(inner objstore.Store) *countingStore {
	return &countingStore{Store: inner}
}

func (c *countingStore) reset() {
	c.gets.Store(0)
	c.bytes.Store(0)
	c.tailGets.Store(0)
	c.dataGets.Store(0)
	c.dataBytes.Store(0)
	c.rangeCalls.Store(0)
}

func (c *countingStore) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	n, err := c.Store.GetRange(ctx, key, r, dst, opts)
	c.gets.Add(1)
	c.rangeCalls.Add(1)
	c.bytes.Add(int64(n))
	if opts.Class == objstore.ClassColumnar || opts.Class == objstore.ClassTextBlob {
		c.dataGets.Add(1)
		c.dataBytes.Add(int64(n))
	}

	return n, err
}

func (c *countingStore) GetRangesCoalesced(ctx context.Context, key string, ranges []objstore.ByteRange, opts objstore.GetOptions, onRange func(idx int, data []byte) error) error {
	var totalBytes int64
	err := c.Store.GetRangesCoalesced(ctx, key, ranges, opts, func(idx int, data []byte) error {
		totalBytes += int64(len(data))

		return onRange(idx, data)
	})
	c.gets.Add(1)
	c.bytes.Add(totalBytes)
	if opts.Class == objstore.ClassColumnar || opts.Class == objstore.ClassTextBlob {
		c.dataGets.Add(1)
		c.dataBytes.Add(totalBytes)
	}

	return err
}

func (c *countingStore) GetTail(ctx context.Context, key string, maxBytes int64, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	data, meta, err := objstore.GetTail(ctx, c.Store, key, maxBytes, opts)
	c.gets.Add(1)
	c.tailGets.Add(1)
	c.bytes.Add(int64(len(data)))

	return data, meta, err
}

// singleExtTables adapts a parquetscan.Source to columnar.Tables + ExternalTables.
type singleExtTables struct {
	open func(ctx context.Context, scan *ir.Scan, now time.Time) (exec.ExternalSource, error)
}

func (singleExtTables) Snapshot(string) (*colstore.Snapshot, bool) { return nil, false }
func (singleExtTables) Names() []string                            { return []string{"main"} }
func (s singleExtTables) External(ctx context.Context, _ string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error) {
	src, err := s.open(ctx, scan, now)

	return src, true, err
}

func runPPLOverStore(
	t *testing.T,
	ctx context.Context,
	store objstore.Store,
	bucket string,
	objects []objstore.ObjectMeta,
	opts parquetscan.SourceOptions,
	ppl string,
) (*columnar.Result, *parquetscan.ScanMetrics) {
	t.Helper()
	metrics := &parquetscan.ScanMetrics{}
	ctx = parquetscan.WithMetrics(ctx, metrics)
	c, err := query.CompileWith(ppl, query.Options{DefaultSource: "main"})
	if err != nil {
		t.Fatalf("compile %q: %v", ppl, err)
	}
	tables := singleExtTables{
		open: func(ctx context.Context, scan *ir.Scan, now time.Time) (exec.ExternalSource, error) {
			o := opts
			o.Filter.Prune = scan.Prune
			o.Filter.Columns = scan.Columns
			o.Filter.Limit = scan.Limit
			o.Filter.Now = now
			o.Filter.Budget = mem.BudgetFrom(ctx)
			if scan.Time != nil && !scan.Time.IsZero() {
				e, l := scan.Time.Resolve(now)
				if !e.IsZero() {
					o.Filter.MinTime = e.UnixNano()
					o.Filter.HasMinTime = true
				}
				if !l.IsZero() {
					o.Filter.MaxTime = l.UnixNano() - 1
					o.Filter.HasMaxTime = true
				}
			}

			return parquetscan.OpenStore(ctx, store, bucket, objects, o)
		},
	}
	res, err := columnar.Run(ctx, c.Plan, tables, columnar.Options{DefaultSource: "main", Workers: 2})
	if err != nil {
		t.Fatalf("run %q: %v", ppl, err)
	}

	return res, metrics
}

type pruneRow struct {
	ID      int64  `parquet:"id"`
	TraceID string `parquet:"trace_id"`
	Service string `parquet:"service,dict"`
	Body    string `parquet:"body"`
	TS      int64  `parquet:"ts,timestamp(nanosecond)"`
}

func writeMultiRGParquet(t *testing.T, groups [][]pruneRow, opts ...parquet.WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[pruneRow](&buf, opts...)
	for _, grp := range groups {
		if _, err := w.Write(grp); err != nil {
			t.Fatalf("write rg: %v", err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("flush rg: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}

	return buf.Bytes()
}

// TestLevel0HivePartitionPruning verifies non-matching Hive partition files are
// pruned with 0 S3 GETs and surviving partition keys materialize as zero-read Const.
func TestLevel0HivePartitionPruning(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()
	cs := newCountingStore(ms)

	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	keys := []string{
		"date=2026-12-01/service=auth/part-0.parquet",
		"date=2026-12-01/service=billing/part-0.parquet",
		"date=2026-12-02/service=auth/part-0.parquet",
		"date=2026-12-02/service=search/part-0.parquet",
	}
	type hiveRow struct {
		ID      int64 `parquet:"id"`
		Latency int64 `parquet:"latency"`
		TS      int64 `parquet:"ts,timestamp(nanosecond)"`
	}
	var objs []objstore.ObjectMeta
	for i, k := range keys {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[hiveRow](&buf)
		rows := []hiveRow{
			{ID: int64(i*10 + 1), Latency: int64(10 * (i + 1)), TS: baseTS + int64(i)*1000},
			{ID: int64(i*10 + 2), Latency: int64(20 * (i + 1)), TS: baseTS + int64(i)*1000 + 1},
		}
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		raw := buf.Bytes()
		meta, err := ms.Put(ctx, k, bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
		if err != nil {
			t.Fatal(err)
		}
		objs = append(objs, meta)
	}

	cs.reset()
	res, metrics := runPPLOverStore(t, ctx, cs, "lake", objs, parquetscan.SourceOptions{},
		`where date = '2026-12-02' AND service = 'search' | stats count() as cnt, sum(latency) as tot by date, service`)

	if metrics.FilesTotal.Load() != 4 || metrics.FilesPrunedHive.Load() != 3 {
		t.Fatalf("expected 3/4 files pruned by Hive, got pruned=%d total=%d", metrics.FilesPrunedHive.Load(), metrics.FilesTotal.Load())
	}
	maps, err := res.MapsContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(maps) != 1 || maps[0]["cnt"].Interface() != int64(2) || maps[0]["tot"].Interface() != int64(120) || maps[0]["service"].Interface() != "search" {
		t.Fatalf("unexpected Hive result: %+v", maps)
	}
}

// TestLevel1RowGroupStatsPruning asserts 100% of non-overlapping row groups are
// skipped with 0 data GETs.
func TestLevel1RowGroupStatsPruning(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()
	cs := newCountingStore(ms)

	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	const numRGs = 10
	groups := make([][]pruneRow, numRGs)
	for g := range numRGs {
		grp := make([]pruneRow, 200)
		for i := range grp {
			id := int64(g*1000 + i)
			grp[i] = pruneRow{
				ID:      id,
				TraceID: fmt.Sprintf("tr-%02d-%04d", g, i),
				Service: fmt.Sprintf("svc-%d", g),
				Body:    strings.Repeat("payload-", 32),
				TS:      baseTS + id*int64(time.Second),
			}
		}
		groups[g] = grp
	}
	raw := writeMultiRGParquet(t, groups)
	meta, err := ms.Put(ctx, "stats.parquet", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
	if err != nil {
		t.Fatal(err)
	}

	// Query targeting a range completely outside all row groups -> 100% pruned, 0 data GETs!
	cs.reset()
	res, metrics := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{},
		`where id >= 999999 | stats count() as cnt`)
	if metrics.RowGroupsTotal.Load() != numRGs || metrics.RowGroupsPrunedStats.Load() != numRGs {
		t.Fatalf("expected %d/%d row groups pruned by stats, got %d/%d",
			numRGs, numRGs, metrics.RowGroupsPrunedStats.Load(), metrics.RowGroupsTotal.Load())
	}
	if cs.dataGets.Load() != 0 {
		t.Fatalf("expected 0 data GETs when all row groups pruned by stats, got %d", cs.dataGets.Load())
	}
	maps, _ := res.MapsContext(ctx)
	if len(maps) != 1 || maps[0]["cnt"].Interface() != int64(0) {
		t.Fatalf("unexpected count: %+v", maps)
	}

	// Query targeting only RG 7 -> 9/10 row groups pruned by stats!
	cs.reset()
	res, metrics = runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{},
		`where id >= 7050 AND id < 7100 | stats count() as cnt`)
	if metrics.RowGroupsPrunedStats.Load() != numRGs-1 {
		t.Fatalf("expected %d row groups pruned, got %d", numRGs-1, metrics.RowGroupsPrunedStats.Load())
	}
	maps, _ = res.MapsContext(ctx)
	if len(maps) != 1 || maps[0]["cnt"].Interface() != int64(50) {
		t.Fatalf("expected cnt=50, got %+v", maps)
	}
}

// TestLevel1BloomFilterPruning verifies XXH64 Split-Block Bloom filters prune
// >= 95% of non-matching row groups on high-cardinality trace_id point lookups
// even when every row group has overlapping min/max string bounds.
func TestLevel1BloomFilterPruning(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()
	cs := newCountingStore(ms)

	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	const numRGs = 25
	groups := make([][]pruneRow, numRGs)
	targetTrace := "550e8400-e29b-41d4-a716-446655440000"
	for g := range numRGs {
		grp := make([]pruneRow, 100)
		// Put sentinel min ("0000...") and max ("ffff...") in every RG so min/max stats CANNOT prune any RG!
		grp[0] = pruneRow{ID: int64(g * 100), TraceID: "00000000-0000-0000-0000-000000000000", Service: "edge", Body: strings.Repeat("B", 512), TS: baseTS}
		grp[99] = pruneRow{ID: int64(g*100 + 99), TraceID: "ffffffff-ffff-ffff-ffff-ffffffffffff", Service: "edge", Body: strings.Repeat("B", 512), TS: baseTS}
		for i := 1; i < 99; i++ {
			tid := fmt.Sprintf("33333333-%04x-4000-8000-%012x", g*1000+i, g*100000+i)
			if g == 13 && i == 42 {
				tid = targetTrace
			}
			grp[i] = pruneRow{
				ID:      int64(g*100 + i),
				TraceID: tid,
				Service: "trace-svc",
				Body:    strings.Repeat("payload-bytes-", 40),
				TS:      baseTS + int64(i),
			}
		}
		groups[g] = grp
	}

	raw := writeMultiRGParquet(t, groups,
		parquet.BloomFilters(parquet.SplitBlockFilter(16, "trace_id")),
	)
	meta, err := ms.Put(ctx, "bloom.parquet", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
	if err != nil {
		t.Fatal(err)
	}

	cs.reset()
	res, metrics := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{},
		fmt.Sprintf(`where trace_id = '%s' | fields id, trace_id, service`, targetTrace))

	if metrics.RowGroupsPrunedStats.Load() != 0 {
		t.Fatalf("expected 0 RG pruned by stats (overlapping bounds), got %d", metrics.RowGroupsPrunedStats.Load())
	}
	if metrics.RowGroupsPrunedBloom.Load() < numRGs-2 {
		t.Fatalf("expected >= %d row groups pruned by Bloom filter, got %d/%d",
			numRGs-2, metrics.RowGroupsPrunedBloom.Load(), numRGs)
	}
	maps, err := res.MapsContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(maps) != 1 || maps[0]["id"].Interface() != int64(13*100+42) {
		t.Fatalf("expected 1 matching row id=1342, got %+v", maps)
	}
}

// TestLevel2PureDictPreFilterAndPageIndex verifies both pure-dictionary pre-filter
// (0 data pages fetched when dict has 0 matching entries despite overlapping min/max)
// and ColumnIndex/OffsetIndex page pruning.
func TestLevel2PureDictPreFilterAndPageIndex(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()
	cs := newCountingStore(ms)

	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	const numRGs = 4
	groups := make([][]pruneRow, numRGs)
	for g := range numRGs {
		grp := make([]pruneRow, 2000)
		for i := range grp {
			svc := "alpha"
			if i%2 == 1 {
				svc = "zeta"
			}
			grp[i] = pruneRow{
				ID:      int64(g*2000 + i),
				TraceID: fmt.Sprintf("t-%06d", g*2000+i),
				Service: svc,
				Body:    strings.Repeat("x", 128),
				TS:      baseTS + int64(g*2000+i)*1000,
			}
		}
		groups[g] = grp
	}
	raw := writeMultiRGParquet(t, groups,
		parquet.PageBufferSize(4096),
	)
	meta, err := ms.Put(ctx, "dict_pages.parquet", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Pure-dict pre-filter: "middle" lies between "alpha" and "zeta" so min/max
	//    cannot prune, yet the dictionary page has 0 matching entries -> 0 data pages read!
	cs.reset()
	res, metrics := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{},
		`where service = 'middle' | fields id, body`)
	if metrics.RowGroupsPrunedDict.Load() != numRGs {
		t.Fatalf("expected all %d row groups pruned by pure-dict pre-filter, got %d", numRGs, metrics.RowGroupsPrunedDict.Load())
	}
	if metrics.Stage1DataBytes.Load() != 0 || metrics.Stage2DataBytes.Load() != 0 {
		t.Fatalf("expected 0 data page bytes read on pure-dict prune, got stage1=%d stage2=%d",
			metrics.Stage1DataBytes.Load(), metrics.Stage2DataBytes.Load())
	}
	maps, _ := res.MapsContext(ctx)
	if len(maps) != 0 {
		t.Fatalf("expected 0 rows, got %d", len(maps))
	}

	// 2. ColumnIndex/OffsetIndex page pruning: query a narrow id slice within RG 1.
	cs.reset()
	res, metrics = runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{},
		`where id >= 2500 AND id < 2510 | fields id, service, body`)
	if metrics.PagesSkipped.Load() == 0 {
		t.Fatalf("expected ColumnIndex/OffsetIndex to skip pages, got PagesSkipped=0")
	}
	maps, _ = res.MapsContext(ctx)
	if len(maps) != 10 {
		t.Fatalf("expected 10 rows, got %d", len(maps))
	}
}

// TestTwoStageLateMaterialization asserts 0 payload column GETs when 0 rows
// survive Stage 1, and >80% byte reduction on a selective query fetching wide payloads.
func TestTwoStageLateMaterialization(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()
	cs := newCountingStore(ms)

	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	const n = 4000
	grp := make([]pruneRow, n)
	for i := range n {
		// Unordered IDs across pages so RG stats/PageIndex cannot prune, forcing Stage 1 to run.
		id := int64((i * 17) % 1000)
		if i == 2500 {
			id = 500
		}
		grp[i] = pruneRow{
			ID:      id,
			TraceID: fmt.Sprintf("tr-%05d", i),
			Service: "svc-a",
			Body:    fmt.Sprintf("row-%05d-%s", i, strings.Repeat("W", 512)),
			TS:      baseTS + int64(i),
		}
	}
	raw := writeMultiRGParquet(t, [][]pruneRow{grp}, parquet.PageBufferSize(16<<10))
	meta, err := ms.Put(ctx, "wide.parquet", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Filter with 0 surviving rows (id = 500 AND trace_id = 'tr-00001' -> never both true)
	//    must fetch 0 bytes of payload column `body`!
	cs.reset()
	res, metrics := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{},
		`where id = 500 AND trace_id = 'tr-00001' | fields id, body`)
	if metrics.Stage2DataBytes.Load() != 0 {
		t.Fatalf("expected 0 payload bytes fetched on 0-survivor filter, got %d", metrics.Stage2DataBytes.Load())
	}
	if metrics.Stage2SkippedBatches.Load() == 0 {
		t.Fatalf("expected Stage2SkippedBatches > 0")
	}
	maps, _ := res.MapsContext(ctx)
	if len(maps) != 0 {
		t.Fatalf("expected 0 rows, got %d", len(maps))
	}

	// 2. Compare full scan payload bytes vs selective 1-row scan payload bytes.
	_, fullMetrics := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{},
		`fields id, body`)
	resSel, selMetrics := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{},
		`where trace_id = 'tr-02500' | fields id, body`)
	maps, _ = resSel.MapsContext(ctx)
	if len(maps) != 1 {
		t.Fatalf("expected 1 surviving row, got %d", len(maps))
	}
	fullBytes := fullMetrics.Stage2DataBytes.Load()
	selBytes := selMetrics.Stage2DataBytes.Load()
	if fullBytes == 0 || selBytes*5 >= fullBytes {
		t.Fatalf("expected late materialization to cut payload bytes by >80%%: full=%d selective=%d", fullBytes, selBytes)
	}
}

// TestCacheHitAndETagInvalidation verifies repeated queries hit L1/NVMe +
// MetadataCache with 0 S3 GETs, and ETag mutation invalidates stale cache entries.
func TestCacheHitAndETagInvalidation(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()
	cs := newCountingStore(ms)

	l1, err := cache.NewL1(cache.L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer l1.Close()

	nvme, err := cache.OpenNVMe(cache.NVMeConfig{
		Dir:           filepath.Join(t.TempDir(), "nvme"),
		DiskBytes:     32 << 20,
		SegmentBytes:  4 << 20,
		HeadroomBytes: -1,
	})
	if err != nil {
		t.Fatalf("OpenNVMe: %v", err)
	}
	defer nvme.Close()

	mc := parquetscan.NewMetadataCache(8 << 20)
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	rawV1 := writeMultiRGParquet(t, [][]pruneRow{{{ID: 1, TraceID: "a", Service: "v1", Body: "body1", TS: baseTS}}})
	metaV1, err := ms.Put(ctx, "cached.parquet", bytes.NewReader(rawV1), objstore.PutOptions{ContentLength: int64(len(rawV1))})
	if err != nil {
		t.Fatal(err)
	}

	opts := parquetscan.SourceOptions{MetaCache: mc, L1Cache: l1, NVMeCache: nvme}

	// Query 1: cold miss -> populates MetadataCache, L1, and NVMe.
	cs.reset()
	res1, _ := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{metaV1}, opts, `fields service, id`)
	if cs.gets.Load() == 0 {
		t.Fatalf("expected cold query to issue S3 GETs")
	}
	m1, _ := res1.MapsContext(ctx)
	if len(m1) != 1 || m1[0]["service"].Interface() != "v1" {
		t.Fatalf("unexpected v1 result: %+v", m1)
	}

	// Query 2: warm repeat -> 0 S3 GETs!
	cs.reset()
	res2, met2 := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{metaV1}, opts, `fields service, id`)
	if cs.gets.Load() != 0 {
		t.Fatalf("expected 0 S3 GETs on warm cached repeat, got %d", cs.gets.Load())
	}
	if met2.FooterCacheHits.Load() == 0 {
		t.Fatalf("expected FooterCacheHits > 0 on warm repeat")
	}
	m2, _ := res2.MapsContext(ctx)
	if len(m2) != 1 || m2[0]["service"].Interface() != "v1" {
		t.Fatalf("unexpected v1 cached result: %+v", m2)
	}

	// Query 3: overwrite object with new content (new ETag) -> cache must not return stale v1!
	rawV2 := writeMultiRGParquet(t, [][]pruneRow{
		{
			{ID: 1, TraceID: "a", Service: "v2", Body: "body2", TS: baseTS},
			{ID: 2, TraceID: "b", Service: "v2", Body: "body2", TS: baseTS + 1},
		},
	})
	metaV2, err := ms.Put(ctx, "cached.parquet", bytes.NewReader(rawV2), objstore.PutOptions{ContentLength: int64(len(rawV2))})
	if err != nil {
		t.Fatal(err)
	}
	if metaV2.ETag == metaV1.ETag {
		t.Fatalf("expected MemStore Put to produce a new ETag")
	}

	cs.reset()
	res3, _ := runPPLOverStore(t, ctx, cs, "b", []objstore.ObjectMeta{metaV2}, opts, `fields service, id`)
	m3, _ := res3.MapsContext(ctx)
	if len(m3) != 2 || m3[0]["service"].Interface() != "v2" {
		t.Fatalf("expected fresh v2 result after ETag mutation, got %+v", m3)
	}
}

// TestMemoryBudgetEnforcement verifies that a tight query memory budget fails
// with *mem.LimitError and releases all reserved buffers (0 leaked bytes).
func TestMemoryBudgetEnforcement(t *testing.T) {
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	grp := make([]pruneRow, 5000)
	for i := range grp {
		grp[i] = pruneRow{
			ID:      int64(i),
			TraceID: fmt.Sprintf("tr-%06d", i),
			Service: fmt.Sprintf("svc-%03d", i%50),
			Body:    strings.Repeat("M", 256),
			TS:      baseTS + int64(i),
		}
	}
	raw := writeMultiRGParquet(t, [][]pruneRow{grp})
	pqPath := filepath.Join(t.TempDir(), "budget.parquet")
	if err := os.WriteFile(pqPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudget(32<<10, cancel) // 32 KiB — far smaller than the 5K wide rows
	defer budget.Close()
	ctx = mem.WithBudget(ctx, budget)

	src, err := parquetscan.OpenLocal(ctx, []string{pqPath}, parquetscan.SourceOptions{})
	if err != nil {
		// Opening itself may already trip a very tight budget; that's also valid if LimitError.
		var le *mem.LimitError
		if errors.As(err, &le) {
			if budget.Used() != 0 {
				t.Fatalf("leaked %d bytes on OpenLocal LimitError", budget.Used())
			}

			return
		}
		t.Fatalf("unexpected OpenLocal error: %v", err)
	}
	defer src.Close()

	plan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{
			{Name: "id", Expr: exec.Col("id", vec.KindInt)},
			{Name: "body", Expr: exec.Col("body", vec.KindString)},
		},
	}
	_, err = exec.RunExternal(ctx, src, plan, exec.Options{Workers: 1, Budget: budget})
	var le *mem.LimitError
	if !errors.As(err, &le) {
		t.Fatalf("expected *mem.LimitError, got %v", err)
	}
	if used := budget.Used(); used != 0 {
		t.Fatalf("expected 0 leaked budget bytes after LimitError, got %d", used)
	}
}

// staticDeleteBitmap implements lake.DeleteBitmap for testing Iceberg-style positional deletes.
type staticDeleteBitmap struct {
	deleted map[int][]int
}

func (d staticDeleteBitmap) DeletedRows(_ string, rgIdx int, numRows int) vec.Bitmap {
	rows := d.deleted[rgIdx]
	if len(rows) == 0 {
		return nil
	}
	bm := make(vec.Bitmap, vec.BitmapWords(numRows))
	for _, r := range rows {
		if r >= 0 && r < numRows {
			bm.Set(r)
		}
	}

	return bm
}

// TestDeleteBitmapExclusion verifies external positional delete bitmaps exclude
// deleted rows before Stage 1/2 output and aggregation.
func TestDeleteBitmapExclusion(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	grp := make([]pruneRow, 10)
	for i := range grp {
		grp[i] = pruneRow{ID: int64(i), TraceID: fmt.Sprintf("t%d", i), Service: "svc", Body: "b", TS: baseTS + int64(i)}
	}
	raw := writeMultiRGParquet(t, [][]pruneRow{grp})
	meta, err := ms.Put(ctx, "del.parquet", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
	if err != nil {
		t.Fatal(err)
	}
	opts := parquetscan.SourceOptions{
		Filter: lake.RowFilter{
			Deletes: staticDeleteBitmap{deleted: map[int][]int{0: {0, 2, 4, 6, 8}}},
		},
	}
	res, _ := runPPLOverStore(t, ctx, ms, "b", []objstore.ObjectMeta{meta}, opts, `stats count() as cnt, sum(id) as tot`)
	maps, err := res.MapsContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Surviving IDs: 1+3+5+7+9 = 25, count = 5.
	if len(maps) != 1 || maps[0]["cnt"].Interface() != int64(5) || maps[0]["tot"].Interface() != int64(25) {
		t.Fatalf("unexpected delete-bitmap result: %+v", maps)
	}
	_ = io.EOF
}

type mapExtTables struct {
	tables map[string]func(ctx context.Context, scan *ir.Scan, now time.Time) (exec.ExternalSource, error)
}

func (m mapExtTables) Snapshot(string) (*colstore.Snapshot, bool) { return nil, false }
func (m mapExtTables) Names() []string {
	names := make([]string, 0, len(m.tables))
	for k := range m.tables {
		names = append(names, k)
	}

	return names
}
func (m mapExtTables) External(ctx context.Context, name string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error) {
	fn, ok := m.tables[name]
	if !ok {
		return nil, false, nil
	}
	src, err := fn(ctx, scan, now)

	return src, true, err
}

// TestWideParquetColumnPruningAcrossJoinUnionWindowCTE verifies that column
// pruning and filter pushdown propagate through SQL CTE, Join, Union, Window,
// and PPL lookup queries over wide Parquet files, cutting object-store bytes
// read by >= 80% compared to an unpruned scan.
func TestWideParquetColumnPruningAcrossJoinUnionWindowCTE(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()
	cs := newCountingStore(ms)

	type wideRow struct {
		ID      int64  `parquet:"id"`
		Service string `parquet:"service,dict"`
		Status  int64  `parquet:"status"`
		Latency int64  `parquet:"latency"`
		TS      int64  `parquet:"ts,timestamp(nanosecond)"`
		P01     string `parquet:"p01"`
		P02     string `parquet:"p02"`
		P03     string `parquet:"p03"`
		P04     string `parquet:"p04"`
		P05     string `parquet:"p05"`
		P06     string `parquet:"p06"`
		P07     string `parquet:"p07"`
		P08     string `parquet:"p08"`
		P09     string `parquet:"p09"`
		P10     string `parquet:"p10"`
		P11     string `parquet:"p11"`
		P12     string `parquet:"p12"`
		P13     string `parquet:"p13"`
		P14     string `parquet:"p14"`
		P15     string `parquet:"p15"`
		P16     string `parquet:"p16"`
		P17     string `parquet:"p17"`
		P18     string `parquet:"p18"`
		P19     string `parquet:"p19"`
		P20     string `parquet:"p20"`
		P21     string `parquet:"p21"`
		P22     string `parquet:"p22"`
		P23     string `parquet:"p23"`
		P24     string `parquet:"p24"`
		P25     string `parquet:"p25"`
		P26     string `parquet:"p26"`
		P27     string `parquet:"p27"`
		P28     string `parquet:"p28"`
		P29     string `parquet:"p29"`
		P30     string `parquet:"p30"`
		P31     string `parquet:"p31"`
		P32     string `parquet:"p32"`
		P33     string `parquet:"p33"`
		P34     string `parquet:"p34"`
		P35     string `parquet:"p35"`
	}
	type dimRow struct {
		Service string `parquet:"service,dict"`
		Owner   string `parquet:"owner,dict"`
		Tier    string `parquet:"tier,dict"`
	}

	const numRows = 2000
	svcs := []string{"checkout", "auth", "billing", "search"}
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	var wideBuf bytes.Buffer
	ww := parquet.NewGenericWriter[wideRow](&wideBuf)
	rows := make([]wideRow, numRows)
	for i := range rows {
		pad := fmt.Sprintf("payload-%06d-%08x-wide-telemetry-column-value", i, i*2654435761)
		status := int64(200)
		if i%10 == 0 {
			status = 500
		} else if i%15 == 0 {
			status = 503
		}
		rows[i] = wideRow{
			ID:      int64(i),
			Service: svcs[i%len(svcs)],
			Status:  status,
			Latency: int64(10 + i%100),
			TS:      baseTS + int64(i)*1000,
			P01:     pad, P02: pad, P03: pad, P04: pad, P05: pad,
			P06: pad, P07: pad, P08: pad, P09: pad, P10: pad,
			P11: pad, P12: pad, P13: pad, P14: pad, P15: pad,
			P16: pad, P17: pad, P18: pad, P19: pad, P20: pad,
			P21: pad, P22: pad, P23: pad, P24: pad, P25: pad,
			P26: pad, P27: pad, P28: pad, P29: pad, P30: pad,
			P31: pad, P32: pad, P33: pad, P34: pad, P35: pad,
		}
	}
	if _, err := ww.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := ww.Close(); err != nil {
		t.Fatal(err)
	}
	wideMeta, err := ms.Put(ctx, "wide.parquet", bytes.NewReader(wideBuf.Bytes()), objstore.PutOptions{ContentLength: int64(wideBuf.Len())})
	if err != nil {
		t.Fatal(err)
	}

	var dimBuf bytes.Buffer
	dw := parquet.NewGenericWriter[dimRow](&dimBuf)
	if _, err := dw.Write([]dimRow{
		{Service: "checkout", Owner: "payments", Tier: "t0"},
		{Service: "auth", Owner: "identity", Tier: "t0"},
		{Service: "billing", Owner: "payments", Tier: "t1"},
		{Service: "search", Owner: "discovery", Tier: "t1"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := dw.Close(); err != nil {
		t.Fatal(err)
	}
	dimMeta, err := ms.Put(ctx, "services.parquet", bytes.NewReader(dimBuf.Bytes()), objstore.PutOptions{ContentLength: int64(dimBuf.Len())})
	if err != nil {
		t.Fatal(err)
	}

	openTable := func(objs []objstore.ObjectMeta) func(context.Context, *ir.Scan, time.Time) (exec.ExternalSource, error) {
		return func(ctx context.Context, scan *ir.Scan, now time.Time) (exec.ExternalSource, error) {
			var o parquetscan.SourceOptions
			o.Filter.Prune = scan.Prune
			o.Filter.Columns = scan.Columns
			o.Filter.Limit = scan.Limit
			o.Filter.Now = now

			return parquetscan.OpenStore(ctx, cs, "b", objs, o)
		}
	}
	tables := mapExtTables{
		tables: map[string]func(context.Context, *ir.Scan, time.Time) (exec.ExternalSource, error){
			"wide":     openTable([]objstore.ObjectMeta{wideMeta}),
			"services": openTable([]objstore.ObjectMeta{dimMeta}),
		},
	}

	run := func(dialect query.Dialect, q string) (*columnar.Result, int64) {
		t.Helper()
		cs.reset()
		c, err := query.CompileWith(q, query.Options{Dialect: dialect, DefaultSource: "wide"})
		if err != nil {
			t.Fatalf("compile %q: %v", q, err)
		}
		res, err := columnar.Run(ctx, c.Plan, tables, columnar.Options{DefaultSource: "wide", Workers: 2})
		if err != nil {
			t.Fatalf("run %q: %v", q, err)
		}

		return res, cs.dataBytes.Load()
	}

	// Unpruned baseline: SELECT * FROM wide
	_, baselineBytes := run(query.DialectSQL, `SELECT * FROM wide`)
	if baselineBytes == 0 {
		t.Fatal("expected non-zero baseline dataBytes")
	}

	cases := []struct {
		name          string
		dialect       query.Dialect
		query         string
		wantRows      int
		baselineScans int64
		maxRatio      float64 // dataBytes / (baselineBytes*baselineScans) must be <= maxRatio
	}{
		{
			name:          "sql_cte_filter_pushdown",
			dialect:       query.DialectSQL,
			query:         `WITH all_rows AS (SELECT * FROM wide) SELECT service, COUNT(*) AS n FROM all_rows WHERE status = 500 GROUP BY service`,
			wantRows:      2, // i%10==0 -> i is even -> only checkout (0) and billing (2)
			baselineScans: 1,
			maxRatio:      0.20,
		},
		{
			name:          "sql_left_join_vectorized",
			dialect:       query.DialectSQL,
			query:         `SELECT s.owner, COUNT(*) AS n FROM wide w LEFT JOIN services s ON w.service = s.service WHERE w.status = 500 GROUP BY s.owner`,
			wantRows:      1, // both checkout & billing belong to payments
			baselineScans: 1,
			maxRatio:      0.20,
		},
		{
			name:          "sql_union_all",
			dialect:       query.DialectSQL,
			query:         `SELECT service, latency FROM wide WHERE status = 500 UNION ALL SELECT service, latency FROM wide WHERE status = 503`,
			wantRows:      267, // 200 (i%10==0) + 67 (i%15==0 && i%10!=0)
			baselineScans: 2,   // two wide table scans
			maxRatio:      0.20,
		},
		{
			name:          "sql_window",
			dialect:       query.DialectSQL,
			query:         `SELECT service, latency, AVG(latency) OVER (PARTITION BY service) AS avg_lat FROM wide WHERE status = 500 LIMIT 10`,
			wantRows:      10,
			baselineScans: 1,
			maxRatio:      0.20,
		},
		{
			name:          "ppl_lookup_stats",
			dialect:       query.DialectPPL,
			query:         `source=wide | lookup services service OUTPUT owner | stats count() as n by owner`,
			wantRows:      3, // payments, identity, discovery
			baselineScans: 1,
			maxRatio:      0.20,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, gotBytes := run(tc.dialect, tc.query)
			if res.Len() != tc.wantRows {
				t.Fatalf("got %d rows, want %d", res.Len(), tc.wantRows)
			}
			base := baselineBytes * tc.baselineScans
			ratio := float64(gotBytes) / float64(base)
			reduction := (1 - ratio) * 100
			t.Logf("%s: baseline=%d B, pruned=%d B (%.1f%% reduction)", tc.name, base, gotBytes, reduction)
			if ratio > tc.maxRatio {
				t.Fatalf("%s: dataBytes=%d vs baseline=%d (ratio=%.3f, reduction=%.1f%% < %.1f%%)",
					tc.name, gotBytes, base, ratio, reduction, (1-tc.maxRatio)*100)
			}
		})
	}
}

func TestSourceScanRecoversWorkerPanic(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	type row struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}
	memStore := objstore.NewMemStore()
	var objects []objstore.ObjectMeta
	for f := range 4 {
		rows := make([]row, 200)
		for i := range rows {
			rows[i] = row{ID: int64(f*1000 + i), Name: fmt.Sprintf("item-%d", i)}
		}
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[row](&buf, parquet.MaxRowsPerRowGroup(50))
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprintf("panic/part-%02d.parquet", f)
		meta, err := memStore.Put(ctx, key, bytes.NewReader(buf.Bytes()), objstore.PutOptions{
			ContentLength: int64(buf.Len()),
		})
		if err != nil {
			t.Fatal(err)
		}
		objects = append(objects, meta)
	}

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("callback_workers_%d", workers), func(t *testing.T) {
			src, err := parquetscan.OpenStore(ctx, memStore, "bkt", objects, parquetscan.SourceOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = src.Close() }()

			var calls atomic.Int32
			err = src.Scan(ctx, exec.ExternalScanReq{
				Paths:   []string{"id", "name"},
				Workers: workers,
			}, func(_ int, _ *exec.ExternalBatch) error {
				if calls.Add(1) == 2 {
					panic("synthetic callback panic")
				}

				return nil
			})
			pe, ok := errors.AsType[*panicerr.Error](err)
			if !ok {
				t.Fatalf("workers=%d: got err=%T (%v), want *panicerr.Error", workers, err, err)
			}
			if pe.Value != "synthetic callback panic" {
				t.Fatalf("workers=%d: got panic value=%v, want synthetic callback panic", workers, pe.Value)
			}
		})

		t.Run(fmt.Sprintf("store_read_workers_%d", workers), func(t *testing.T) {
			fs := objstore.NewFaultStore(memStore)
			src, err := parquetscan.OpenStore(ctx, fs, "bkt", objects, parquetscan.SourceOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = src.Close() }()

			fs.SetHook(func(op objstore.Op, _ string, seq int64) objstore.FaultAction {
				// Let footers open, then panic during data page range reads.
				if op == objstore.OpGetRange && seq >= 4 {
					panic("synthetic store panic")
				}

				return objstore.FaultAction{}
			})

			err = src.Scan(ctx, exec.ExternalScanReq{
				Paths:   []string{"id", "name"},
				Workers: workers,
			}, func(_ int, _ *exec.ExternalBatch) error {
				return nil
			})
			pe, ok := errors.AsType[*panicerr.Error](err)
			if !ok {
				t.Fatalf("workers=%d: got err=%T (%v), want *panicerr.Error", workers, err, err)
			}
			if pe.Value != "synthetic store panic" {
				t.Fatalf("workers=%d: got panic value=%v, want synthetic store panic", workers, pe.Value)
			}
		})
	}
}
