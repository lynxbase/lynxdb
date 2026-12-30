package lakeexec_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/compress/snappy"
	"github.com/lynxbase/parquet-go/compress/zstd"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	lakeexec "github.com/lynxbase/lynxdb/pkg/lake/exec"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type otelLogRow struct {
	Timestamp    int64             `parquet:"_time,timestamp(nanosecond)"`
	SeverityText string            `parquet:"severity_text"`
	ServiceName  string            `parquet:"service_name"`
	Host         string            `parquet:"host"`
	Body         string            `parquet:"body"`
	TraceID      string            `parquet:"trace_id"`
	LatencyMS    int64             `parquet:"latency_ms"`
	StatusCode   int64             `parquet:"status_code"`
	Attributes   map[string]string `parquet:"attributes"`
	Tags         []string          `parquet:"tags"`
}

func compilePPL(t *testing.T, pplStr string) exec.Node {
	t.Helper()
	c, err := query.CompileWith(pplStr, query.Options{DefaultSource: "lake"})
	if err != nil {
		t.Fatalf("compile PPL %q: %v", pplStr, err)
	}
	node, err := irplan.Plan(c.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0).UTC()})
	if err != nil {
		t.Fatalf("irplan %q: %v", pplStr, err)
	}

	return node
}

func formatResultCanonical(res *exec.Result) []string {
	lines := make([]string, 0, res.Rows)
	for r := range res.Rows {
		var sb strings.Builder
		for c := range res.Columns {
			if c > 0 {
				sb.WriteByte('|')
			}
			sb.WriteString(res.Columns[c].Name)
			sb.WriteByte('=')
			v := res.Value(r, c)
			switch v.Kind {
			case 0:
				sb.WriteString("<nil>")
			case vec.KindBool:
				fmt.Fprintf(&sb, "%v", v.Bool)
			case vec.KindInt:
				fmt.Fprintf(&sb, "%d", v.Int)
			case vec.KindFloat:
				if math.IsNaN(v.Float) {
					sb.WriteString("NaN")
				} else {
					fmt.Fprintf(&sb, "%.6f", v.Float)
				}
			case vec.KindString, vec.KindVariant:
				sb.Write(v.Bytes)
			default:
				sb.WriteString("<null>")
			}
		}
		lines = append(lines, sb.String())
	}
	slices.Sort(lines)

	return lines
}

func makeOtelRows(fileIdx, count int, baseTime int64, needleTrace string) []otelLogRow {
	severities := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	services := []string{"checkout", "billing", "auth", "catalog", "gateway"}
	hosts := []string{"host-a", "host-b", "host-c", "host-d"}
	rows := make([]otelLogRow, count)
	for i := range count {
		sev := severities[(fileIdx+i)%len(severities)]
		svc := services[(fileIdx*3+i)%len(services)]
		host := hosts[(fileIdx+i*2)%len(hosts)]
		trace := fmt.Sprintf("tr-%02d-%06d-%08x-%08x", fileIdx, i, i*2654435761, fileIdx*40503+i)
		body := fmt.Sprintf("request completed ok path=/api/v1/item/%d client=web-%d region=eu-north-1", i%50, i%17)
		lat := int64(20 + (i*17+fileIdx*13)%980)
		status := int64(200)

		if i%5 == 0 {
			body = fmt.Sprintf("upstream timeout after %dms waiting for pool shard=%d", 40+(i%5), i%13)
			status = 504
		}
		if i%41 == 0 {
			body = fmt.Sprintf("database deadlock detected while acquiring checkout lock shard=%d", i%19)
			status = 503
		}
		if i%59 == 0 {
			body = fmt.Sprintf("connection pool exhausted during retry burst peer=db-%d", i%11)
			status = 503
		}
		if needleTrace != "" && i == count/2 {
			trace = needleTrace
			body = "unique needle trace event deadlock checkout"
			svc = "checkout"
			sev = "ERROR"
			status = 500
		}

		rows[i] = otelLogRow{
			Timestamp:    baseTime + int64(fileIdx)*int64(time.Hour) + int64(i)*int64(time.Second),
			SeverityText: sev,
			ServiceName:  svc,
			Host:         host,
			TraceID:      trace,
			Body:         body,
			LatencyMS:    lat,
			StatusCode:   status,
			Attributes:   map[string]string{"env": "prod", "svc": svc},
			Tags:         []string{sev, svc},
		}
	}

	return rows
}

func writeMixedParquetFile(t *testing.T, rows []otelLogRow, style int) []byte {
	t.Helper()
	var buf bytes.Buffer
	var opts []parquet.WriterOption
	switch style % 3 {
	case 0:
		// Legacy Spark v1 style: DataPage v1, Snappy, NO OffsetIndex.
		opts = []parquet.WriterOption{
			parquet.Compression(&snappy.Codec{}),
			parquet.PageBufferSize(4096),
			parquet.MaxRowsPerRowGroup(1500),
			parquet.DataPageVersion(1),
		}
	case 1:
		// PyArrow v2 style: DataPage v2, Zstd.
		opts = []parquet.WriterOption{
			parquet.Compression(&zstd.Codec{}),
			parquet.PageBufferSize(4096),
			parquet.MaxRowsPerRowGroup(1500),
			parquet.DataPageVersion(2),
		}
	default:
		// DuckDB Snappy/Zstd style.
		opts = []parquet.WriterOption{
			parquet.Compression(&snappy.Codec{}),
			parquet.PageBufferSize(8192),
			parquet.MaxRowsPerRowGroup(1500),
		}
	}
	w := parquet.NewGenericWriter[otelLogRow](&buf, opts...)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("write parquet style %d: %v", style, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet style %d: %v", style, err)
	}

	return buf.Bytes()
}

func putBytes(t *testing.T, store objstore.Store, key string, data []byte) objstore.ObjectMeta {
	t.Helper()
	meta, err := store.Put(context.Background(), key, bytes.NewReader(data), objstore.PutOptions{
		ContentLength: int64(len(data)),
	})
	if err != nil {
		t.Fatalf("put %q: %v", key, err)
	}

	return meta
}

func counterValue(t *testing.T, cv *prometheus.CounterVec, labels ...string) float64 {
	t.Helper()
	var m dto.Metric
	if err := cv.WithLabelValues(labels...).Write(&m); err != nil {
		t.Fatalf("read metric %v: %v", labels, err)
	}

	return m.GetCounter().GetValue()
}

func TestDifferentialOracleAndHybridCoverage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	baseTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	const numFiles = 10
	const rowsPerFile = 1200
	needleTrace := "550e8400-e29b-41d4-a716-446655440000"

	srcStore := objstore.NewMemStore()
	type fileMeta struct {
		key  string
		uri  string
		meta objstore.ObjectMeta
	}
	var metas []fileMeta
	for i := range numFiles {
		nt := ""
		if i == 7 {
			nt = needleTrace
		}
		rows := makeOtelRows(i, rowsPerFile, baseTime, nt)
		raw := writeMixedParquetFile(t, rows, i)
		key := fmt.Sprintf("otel/part-%04d.parquet", i)
		m := putBytes(t, srcStore, key, raw)
		metas = append(metas, fileMeta{
			key:  key,
			uri:  "s3://test-lake/" + key,
			meta: m,
		})
	}

	queries := []struct {
		name      string
		ppl       string
		tier0Zero bool // expects 0 Parquet GETs at 100% coverage
		tier1Win  bool // expects reduced Parquet bytes vs Tier 2 at 100% coverage
	}{
		{name: "Q-Meta-0-PlainCount", ppl: "stats count()", tier0Zero: true},
		{name: "Q-Meta-1-SeverityCounts", ppl: "stats count() by severity_text", tier0Zero: true},
		{name: "Q-Meta-2-TimeHistogram", ppl: "stats count() by span(_time, 1h)", tier0Zero: true},
		{name: "Q-Meta-3-WordCount", ppl: "where match(body, 'timeout') | stats count()", tier0Zero: true},
		{name: "Q-Meta-3b-PrefixCount", ppl: "where match_bool_prefix(body, 'time') | stats count()", tier0Zero: true},
		{name: "Q-Needle-1-TraceID", ppl: fmt.Sprintf("where trace_id = '%s' | fields _time, service_name, body", needleTrace), tier1Win: true},
		{name: "Q-Needle-2-MultiWordAndFilter", ppl: "where match(body, 'deadlock') and service_name = 'checkout' | fields _time, host, body | head 100", tier1Win: true},
		{name: "Q-Or-SlimTeddy", ppl: "where match(body, 'deadlock') or match(body, 'exhausted') | stats count() by service_name"},
		{name: "Q-Phrase", ppl: `where match(body, '"timeout after"') | stats count()`},
		{name: "Q-Substr-Like", ppl: "where like(body, '%after 42ms%') | stats count()"},
		{name: "Q-Substr-1-Regex", ppl: "where regexp_match(body, 'timeout after [0-9]+ms waiting') | stats count() by service_name"},
		{name: "Q-NumRange-Agg", ppl: "where latency_ms >= 500 and latency_ms <= 900 | stats count(), avg(latency_ms), max(latency_ms) by service_name"},
		{name: "Q-TopN-Sort", ppl: "where status_code = 503 | fields _time, service_name, status_code | sort - _time | head 10"},
		{name: "Q-FreeText-MatchAny", ppl: "deadlock | stats count()"},
	}

	// Build 4 index stores for 0%, 50%, 90% (~95%), and 100% sidecar coverage.
	coverages := []struct {
		name       string
		indexCount int
		puffin     bool
	}{
		{name: "cov_0pct", indexCount: 0},
		{name: "cov_50pct", indexCount: 5},
		{name: "cov_90pct", indexCount: 9},
		{name: "cov_100pct", indexCount: 10},
		{name: "cov_100pct_puffin", indexCount: 10, puffin: true},
	}

	// Compute ScanText=true reference oracle over raw Tier 2 Parquet first.
	oracle := make(map[string][]string, len(queries))
	tier2Bytes := make(map[string]int64, len(queries))
	{
		cat := &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "test-lake"}
		for _, q := range queries {
			tel := &lakeexec.QueryTelemetry{}
			src := &lakeexec.LakeSource{
				Catalog:         cat,
				SourceStore:     srcStore,
				TableURI:        "s3://test-lake/otel/",
				DisableSidecars: true,
				Metrics:         lakeexec.NewMetrics(nil),
				Telemetry:       tel,
			}
			plan := compilePPL(t, q.ppl)
			res, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: 2, ScanText: true})
			if err != nil {
				t.Fatalf("oracle %s failed: %v", q.name, err)
			}
			oracle[q.name] = formatResultCanonical(res)
			tier2Bytes[q.name] = tel.ParquetBytes.Load()
		}
	}

	for _, cov := range coverages {
		idxStore := objstore.NewMemStore()
		reg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
			Store:              idxStore,
			IndexBucket:        "test-idx",
			IndexPrefix:        "otel-idx/",
			KeyPrefix:          "otel-idx/",
			DeferManifestFlush: true,
		})
		if err != nil {
			t.Fatalf("registry %s: %v", cov.name, err)
		}
		for i := range cov.indexCount {
			m := metas[i]
			task := indexer.Task{
				SourceURI:  m.uri,
				SourceSize: m.meta.Size,
				SourceETag: m.meta.ETag,
			}
			res, err := indexer.BuildSidecar(ctx, srcStore, idxStore, task, indexer.BuildOptions{
				IndexBucket:      "test-idx",
				IndexPrefix:      "otel-idx/",
				IndexKeyPrefix:   "otel-idx/",
				Registry:         reg,
				VBlockRows:       4096,
				MaxOverheadRatio: 0.25,
				Puffin:           cov.puffin,
			})
			if err != nil {
				t.Fatalf("build sidecar %s file %d: %v", cov.name, i, err)
			}
			if err := reg.Publish(ctx, task, res.Ref); err != nil {
				t.Fatalf("publish sidecar: %v", err)
			}
		}
		if cov.indexCount > 0 {
			if err := reg.Flush(ctx); err != nil {
				t.Fatalf("flush manifest: %v", err)
			}
		}

		cat := &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "test-lake"}
		for _, q := range queries {
			for _, workers := range []int{1, 4} {
				tel := &lakeexec.QueryTelemetry{}
				metrics := lakeexec.NewMetrics(nil)
				src := &lakeexec.LakeSource{
					Catalog:     cat,
					Registry:    reg,
					SourceStore: srcStore,
					IndexStore:  idxStore,
					TableURI:    "s3://test-lake/otel/",
					Metrics:     metrics,
					Telemetry:   tel,
				}
				plan := compilePPL(t, q.ppl)
				res, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("%s/%s (w=%d): RunLake failed: %v", cov.name, q.name, workers, err)
				}
				got := formatResultCanonical(res)
				want := oracle[q.name]
				if !slices.Equal(got, want) {
					t.Fatalf("%s/%s (w=%d): result mismatch\ngot:  %v\nwant: %v", cov.name, q.name, workers, got, want)
				}

				if cov.indexCount == numFiles && q.tier0Zero {
					if tel.ParquetGets.Load() != 0 {
						t.Fatalf("%s/%s: Tier 0 issued %d Parquet GETs, want 0", cov.name, q.name, tel.ParquetGets.Load())
					}
					if tel.Tier0Blocks.Load() == 0 {
						t.Fatalf("%s/%s: expected Tier0Blocks > 0", cov.name, q.name)
					}
				}
				if cov.indexCount == numFiles && q.tier1Win {
					if t2 := tier2Bytes[q.name]; t2 > 0 && tel.ParquetBytes.Load() >= t2 {
						t.Fatalf("%s/%s: expected Tier 1 Parquet bytes (%d) < Tier 2 (%d)",
							cov.name, q.name, tel.ParquetBytes.Load(), t2)
					}
				}
			}
		}
	}
}

func TestIcebergDeletesAndSchemaEvolution(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	baseTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixNano()

	// Physical Parquet files use legacy column name "msg" (FieldID 4) which
	// evolved to "body" in Iceberg schema v2!
	type legacyRow struct {
		ID       int64  `parquet:"id"`
		Time     int64  `parquet:"_time,timestamp(nanosecond)"`
		Severity string `parquet:"severity_text"`
		Msg      string `parquet:"msg"`
	}
	legacySchema := parquet.NewSchema("root", parquet.Group{
		"id":            parquet.FieldID(parquet.Int(64), 1),
		"_time":         parquet.FieldID(parquet.Timestamp(parquet.Nanosecond), 2),
		"severity_text": parquet.FieldID(parquet.String(), 3),
		"msg":           parquet.FieldID(parquet.String(), 4),
	})

	writeLegacy := func(rows []legacyRow) []byte {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[legacyRow](&buf, legacySchema, parquet.MaxRowsPerRowGroup(2000))
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	// File 1 (seq=1): 6 rows -> row 1 deleted by positional Parquet, row 2 deleted by Puffin DV, row 3 deleted by equality delete (id=103).
	f1Rows := []legacyRow{
		{ID: 100, Time: baseTime + 1, Severity: "ERROR", Msg: "timeout alpha"},
		{ID: 101, Time: baseTime + 2, Severity: "ERROR", Msg: "timeout pos_deleted"},
		{ID: 102, Time: baseTime + 3, Severity: "WARN", Msg: "timeout puffin_deleted"},
		{ID: 103, Time: baseTime + 4, Severity: "ERROR", Msg: "timeout eq_deleted"},
		{ID: 104, Time: baseTime + 5, Severity: "INFO", Msg: "ok normal"},
		{ID: 105, Time: baseTime + 6, Severity: "WARN", Msg: "timeout surviving"},
	}
	// File 2 (seq=3): 1204 rows (> 100 KiB text) so "msg" (FieldID 4 -> evolved "body")
	// builds a real WordIndex; row 0 deleted by Puffin DV (NO equality deletes apply
	// because eq del seq=2 < file2 seq=3).
	f2Rows := make([]legacyRow, 0, 1204)
	f2Rows = append(f2Rows,
		legacyRow{ID: 103, Time: baseTime + 10, Severity: "INFO", Msg: "upstream request timeout puffin_deleted_f2 on gateway node"},
		legacyRow{ID: 201, Time: baseTime + 11, Severity: "ERROR", Msg: "upstream request timeout f2_live_1 on checkout service"},
		legacyRow{ID: 202, Time: baseTime + 12, Severity: "ERROR", Msg: "upstream request timeout f2_live_2 on checkout service"},
		legacyRow{ID: 203, Time: baseTime + 13, Severity: "INFO", Msg: "healthy response served from edge cache"},
	)
	for i := range 1200 {
		msg := fmt.Sprintf("normal background health check completed successfully worker=%d latency=%dms cluster=eu-north-1", i%8, 10+i%5)
		f2Rows = append(f2Rows, legacyRow{
			ID:       int64(1000 + i),
			Time:     baseTime + 100 + int64(i),
			Severity: "INFO",
			Msg:      msg,
		})
	}

	f1Bytes := writeLegacy(f1Rows)
	f2Bytes := writeLegacy(f2Rows)
	f1Meta := putBytes(t, store, "tbl/data/f1.parquet", f1Bytes)
	f2Meta := putBytes(t, store, "tbl/data/f2.parquet", f2Bytes)

	// Index both files into .lxidx sidecars with Iceberg FieldIDs preserved!
	reg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx",
		IndexPrefix:        "tbl/",
		KeyPrefix:          "tbl/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		uri  string
		meta objstore.ObjectMeta
	}{
		{"s3://lake/tbl/data/f1.parquet", f1Meta},
		{"s3://lake/tbl/data/f2.parquet", f2Meta},
	} {
		task := indexer.Task{
			SourceURI:  item.uri,
			SourceSize: item.meta.Size,
			SourceETag: item.meta.ETag,
		}
		res, err := indexer.BuildSidecar(ctx, store, idxStore, task, indexer.BuildOptions{
			IndexBucket:      "idx",
			IndexPrefix:      "tbl/",
			IndexKeyPrefix:   "tbl/",
			Registry:         reg,
			VBlockRows:       4096,
			MaxOverheadRatio: 1.0,
		})
		if err != nil {
			t.Fatalf("build sidecar %s: %v", item.uri, err)
		}
		if err := reg.Publish(ctx, task, res.Ref); err != nil {
			t.Fatal(err)
		}
	}
	if err := reg.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	// Build a direct catalog returning f1 & f2 with FieldID evolution ("body" -> 4),
	// positional deletes (Parquet + Puffin DV), and equality deletes on f1 only.
	dvF1 := roaring64.New()
	dvF1.AddMany([]uint64{1, 2}) // pos delete + puffin DV
	dvF2 := roaring64.New()
	dvF2.Add(0) // puffin DV only on f2

	evolvedFields := map[string]int32{
		"id":            1,
		"_time":         2,
		"severity_text": 3,
		"body":          4, // renamed from physical "msg"!
	}

	// Test A: File 2 ONLY (positional/Puffin DV deletes, NO equality deletes):
	// Single-word count on renamed column "body" must subtract DV and issue 0 Parquet GETs!
	f2OnlyCat := staticCatalog{
		files: []catalog.LakeFile{
			{
				URI:               "s3://lake/tbl/data/f2.parquet",
				Size:              f2Meta.Size,
				ETag:              f2Meta.ETag,
				FieldIDByName:     evolvedFields,
				PositionalDeletes: dvF2,
				SequenceNumber:    3,
			},
		},
	}
	{
		tel := &lakeexec.QueryTelemetry{}
		src := &lakeexec.LakeSource{
			Catalog:     f2OnlyCat,
			Registry:    reg,
			SourceStore: store,
			IndexStore:  idxStore,
			TableURI:    "s3://lake/tbl",
			Metrics:     lakeexec.NewMetrics(nil),
			Telemetry:   tel,
		}
		plan := compilePPL(t, "where match(body, 'timeout') | stats count()")
		res, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: 1})
		if err != nil {
			t.Fatalf("f2 word count with Puffin DV: %v", err)
		}
		// f2 has 3 "timeout" rows (0, 1, 2), row 0 deleted -> exact count must be 2 with 0 Parquet GETs!
		if got := res.Value(0, 0).Int; got != 2 {
			t.Fatalf("f2 word count with Puffin DV: got %d, want 2", got)
		}
		if tel.ParquetGets.Load() != 0 {
			t.Fatalf("expected 0 Parquet GETs for single-word count with positional delete bitmap, got %d", tel.ParquetGets.Load())
		}
	}

	// Test B: Both files combined (f1 has positional + Puffin DV + equality delete id=103; f2 has Puffin DV).
	fullCat := staticCatalog{
		files: []catalog.LakeFile{
			{
				URI:                "s3://lake/tbl/data/f1.parquet",
				Size:               f1Meta.Size,
				ETag:               f1Meta.ETag,
				FieldIDByName:      evolvedFields,
				PositionalDeletes:  dvF1,
				HasEqualityDeletes: true,
				EqualityDeleteCols: []int32{1},
				EqualityDeleteSets: []catalog.EqualityDeleteSet{
					{
						SequenceNumber: 2,
						FieldIDs:       []int32{1},
						Rows:           [][]catalog.EqualityValue{{{Kind: catalog.EqKindInt, Int: 103}}},
					},
				},
				SequenceNumber: 1,
			},
			{
				URI:               "s3://lake/tbl/data/f2.parquet",
				Size:              f2Meta.Size,
				ETag:              f2Meta.ETag,
				FieldIDByName:     evolvedFields,
				PositionalDeletes: dvF2,
				SequenceNumber:    3,
			},
		},
	}

	// Surviving rows:
	// f1: id=100 (ERROR, timeout alpha), id=104 (INFO, ok normal), id=105 (WARN, timeout surviving) -> 3 rows, 2 timeout
	// f2: id=201 (ERROR, timeout f2_live_1), id=202 (ERROR, timeout f2_live_2), id=203 (INFO, healthy) -> 3 rows, 2 timeout
	// Total: 6 rows, 4 timeout; severity_text: ERROR=3, INFO=2, WARN=1.
	for _, disableSidecar := range []bool{false, true} {
		src := &lakeexec.LakeSource{
			Catalog:         fullCat,
			Registry:        reg,
			SourceStore:     store,
			IndexStore:      idxStore,
			TableURI:        "s3://lake/tbl",
			DisableSidecars: disableSidecar,
			Metrics:         lakeexec.NewMetrics(nil),
		}

		// 1. Word count on renamed column "body": must disable Tier 0 on f1 (equality deletes) and return 4.
		res1, err := exec.RunLake(ctx, src, compilePPL(t, "where match(body, 'timeout') | stats count()"), exec.Options{Workers: 2})
		if err != nil {
			t.Fatalf("disableSidecar=%v word count: %v", disableSidecar, err)
		}
		if got := res1.Value(0, 0).Int; got != 4 {
			t.Fatalf("disableSidecar=%v word count: got %d, want 4", disableSidecar, got)
		}

		// 2. Group count by severity_text: must return ERROR=3, INFO=2, WARN=1 (Tier 0 disabled on deletes!).
		res2, err := exec.RunLake(ctx, src, compilePPL(t, "stats count() by severity_text"), exec.Options{Workers: 2})
		if err != nil {
			t.Fatalf("disableSidecar=%v group count: %v", disableSidecar, err)
		}
		gotSev := make(map[string]int64)
		sevCol, cntCol := -1, -1
		for c, col := range res2.Columns {
			if col.Name == "severity_text" {
				sevCol = c
			} else {
				cntCol = c
			}
		}
		if sevCol < 0 || cntCol < 0 {
			t.Fatalf("disableSidecar=%v missing columns in %+v", disableSidecar, res2.Columns)
		}
		for r := range res2.Rows {
			gotSev[string(res2.Value(r, sevCol).Bytes)] = res2.Value(r, cntCol).Int
		}
		if gotSev["ERROR"] != 3 || gotSev["INFO"] != 1202 || gotSev["WARN"] != 1 || len(gotSev) != 3 {
			t.Fatalf("disableSidecar=%v unexpected severity counts: %+v", disableSidecar, gotSev)
		}

		// 3. Projection on renamed column "body": deleted IDs 101, 102, 103 must never appear!
		res3, err := exec.RunLake(ctx, src, compilePPL(t, "where match(body, 'timeout') | fields id, body"), exec.Options{Workers: 2})
		if err != nil {
			t.Fatalf("disableSidecar=%v projection: %v", disableSidecar, err)
		}
		if res3.Rows != 4 {
			t.Fatalf("disableSidecar=%v projection rows: got %d, want 4", disableSidecar, res3.Rows)
		}
		for r := range res3.Rows {
			id := res3.Value(r, 0).Int
			if id == 101 || id == 102 || id == 103 {
				t.Fatalf("disableSidecar=%v leaked deleted row id=%d", disableSidecar, id)
			}
		}
	}
}

type staticCatalog struct {
	files []catalog.LakeFile
}

func (s staticCatalog) ListFiles(_ context.Context, _ string, _ int64) ([]catalog.LakeFile, error) {
	return s.files, nil
}

func TestFaultInjectionAndFallback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	baseTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	rows := makeOtelRows(0, 1500, baseTime, "needle-fault-0001")
	pqBytes := writeMixedParquetFile(t, rows, 0)

	setupLake := func(t *testing.T) (srcStore, idxStore *objstore.MemStore, reg *indexer.ShadowPrefixRegistry, sidecarKey string, fileMeta objstore.ObjectMeta, ref indexer.SidecarRef) {
		t.Helper()
		srcStore = objstore.NewMemStore()
		idxStore = objstore.NewMemStore()
		fileMeta = putBytes(t, srcStore, "lake/f0.parquet", pqBytes)
		var err error
		reg, err = indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
			Store:              idxStore,
			IndexBucket:        "idx",
			IndexPrefix:        "p/",
			KeyPrefix:          "p/",
			DeferManifestFlush: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		task := indexer.Task{
			SourceURI:  "s3://src/lake/f0.parquet",
			SourceSize: fileMeta.Size,
			SourceETag: fileMeta.ETag,
		}
		res, err := indexer.BuildSidecar(ctx, srcStore, idxStore, task, indexer.BuildOptions{
			IndexBucket:      "idx",
			IndexPrefix:      "p/",
			IndexKeyPrefix:   "p/",
			Registry:         reg,
			VBlockRows:       4096,
			MaxOverheadRatio: 0.80,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := reg.Publish(ctx, task, res.Ref); err != nil {
			t.Fatal(err)
		}
		if err := reg.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		sidecarKey = reg.SidecarKey(task, false)

		return srcStore, idxStore, reg, sidecarKey, fileMeta, res.Ref
	}

	// Reference expected answer for `where match(body, 'timeout') | stats count()`.
	refCount := func(t *testing.T, srcStore objstore.Store) int64 {
		t.Helper()
		src := &lakeexec.LakeSource{
			Catalog:         &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
			SourceStore:     srcStore,
			TableURI:        "s3://src/lake/",
			DisableSidecars: true,
			Metrics:         lakeexec.NewMetrics(nil),
		}
		res, err := exec.RunLake(ctx, src, compilePPL(t, "where match(body, 'timeout') | stats count()"), exec.Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}

		return res.Value(0, 0).Int
	}

	t.Run("S3_503_SlowDown_Retry", func(t *testing.T) {
		srcStore, idxStore, reg, _, _, _ := setupLake(t)
		want := refCount(t, srcStore)

		var injected atomic.Int32
		faultSrc := objstore.NewFaultStore(srcStore)
		faultSrc.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
			if op == objstore.OpGetRange && injected.Add(1) <= 2 {
				return objstore.FaultAction{Err: objstore.ErrThrottled}
			}

			return objstore.FaultAction{}
		})
		src := &lakeexec.LakeSource{
			Catalog:          &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
			Registry:         reg,
			SourceStore:      faultSrc,
			IndexStore:       idxStore,
			TableURI:         "s3://src/lake/",
			RetryMaxAttempts: 5,
			RetryBaseBackoff: time.Millisecond,
			RetryMaxBackoff:  5 * time.Millisecond,
			Metrics:          lakeexec.NewMetrics(nil),
		}
		res, err := exec.RunLake(ctx, src, compilePPL(t, "where match(body, 'deadlock') | fields _time, body"), exec.Options{Workers: 1})
		if err != nil {
			t.Fatalf("expected retry recovery from 503 SlowDown, got %v", err)
		}
		if res.Rows == 0 || want == 0 {
			t.Fatalf("unexpected empty rows")
		}
	})

	t.Run("BitFlip_Hotcache_And_CacheEviction", func(t *testing.T) {
		srcStore, idxStore, reg, sidecarKey, _, _ := setupLake(t)
		want := refCount(t, srcStore)

		// Corrupt HOTCACHE bytes in sidecar object.
		raw, _, err := objstore.GetObject(ctx, idxStore, sidecarKey, objstore.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		corrupt := bytes.Clone(raw)
		corrupt[len(corrupt)-lxidx.TrailerSize-8] ^= 0xAA
		putBytes(t, idxStore, sidecarKey, corrupt)

		l1, err := cache.NewL1(cache.L1Config{MaxBytes: 8 << 20})
		if err != nil {
			t.Fatal(err)
		}
		defer l1.Close()
		l2, err := cache.OpenNVMe(cache.NVMeConfig{
			Dir:           t.TempDir(),
			DiskBytes:     16 << 20,
			SegmentBytes:  4 << 20,
			HeadroomBytes: -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer l2.Close()

		var corruptEvents atomic.Int32
		metrics := lakeexec.NewMetrics(nil)
		tel := &lakeexec.QueryTelemetry{}
		src := &lakeexec.LakeSource{
			Catalog:     &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
			Registry:    reg,
			SourceStore: srcStore,
			IndexStore:  idxStore,
			TableURI:    "s3://src/lake/",
			L1Cache:     l1,
			L2Cache:     l2,
			Metrics:     metrics,
			Telemetry:   tel,
			OnCorruptSidecar: func(_ catalog.LakeFile, _ indexer.SidecarRef, _ error) {
				corruptEvents.Add(1)
			},
		}

		res, err := exec.RunLake(ctx, src, compilePPL(t, "where match(body, 'timeout') | stats count()"), exec.Options{Workers: 1})
		if err != nil {
			t.Fatalf("expected transparent Tier 2 fallback on corrupt HOTCACHE, got %v", err)
		}
		if got := res.Value(0, 0).Int; got != want {
			t.Fatalf("got %d, want %d", got, want)
		}
		if corruptEvents.Load() != 1 {
			t.Fatalf("expected 1 OnCorruptSidecar callback, got %d", corruptEvents.Load())
		}
		if c := counterValue(t, metrics.SidecarFallbackTotal, "corrupt"); c != 1 {
			t.Fatalf("expected lynxdb_lake_sidecar_fallback_total{reason=corrupt}=1, got %v", c)
		}
	})

	t.Run("BitFlip_Region1_Filter_Region2_WordDir_Region3_WordLists", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			region string
			ppl    string
		}{
			{name: "filter_page", region: "region1", ppl: "where match(body, 'deadlock') | fields _time, host, body"},
			{name: "word_dir_tier0", region: "region2", ppl: "where match(body, 'timeout') | stats count()"},
			{name: "word_lists_tier1", region: "region3", ppl: "where match(body, 'timeout') | fields _time, body"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srcStore, idxStore, reg, sidecarKey, _, _ := setupLake(t)
				// Compute reference result before corrupting.
				refSrc := &lakeexec.LakeSource{
					Catalog:         &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
					SourceStore:     srcStore,
					TableURI:        "s3://src/lake/",
					DisableSidecars: true,
					Metrics:         lakeexec.NewMetrics(nil),
				}
				refRes, err := exec.RunLake(ctx, refSrc, compilePPL(t, tc.ppl), exec.Options{Workers: 1})
				if err != nil {
					t.Fatal(err)
				}
				want := formatResultCanonical(refRes)

				raw, _, err := objstore.GetObject(ctx, idxStore, sidecarKey, objstore.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				tr, err := lxidx.ParseTrailer(raw[len(raw)-lxidx.TrailerSize:])
				if err != nil {
					t.Fatal(err)
				}
				corrupt := bytes.Clone(raw)
				switch tc.region {
				case "region1":
					if tr.Region2Off <= lxidx.HeaderSize+4 {
						t.Fatalf("expected non-empty Region 1 (Region2Off=%d)", tr.Region2Off)
					}
					// Flip a byte inside every 4 KiB page of Region 1 so whichever stripe
					// the query token hashes to fails its page CRC32C check.
					for off := uint64(lxidx.HeaderSize); off < tr.Region2Off; off += lxidx.FilterPageSize {
						corrupt[off+2] ^= 0xFF
					}
				case "region2":
					if tr.HotcacheOff <= tr.Region2Off+4 {
						t.Fatalf("expected non-empty Region 2 (Region2Off=%d HotcacheOff=%d)", tr.Region2Off, tr.HotcacheOff)
					}
					corrupt[tr.Region2Off+2] ^= 0xFF
				case "region3":
					if tr.HotcacheOff <= tr.Region2Off+16 {
						t.Fatalf("expected non-empty Region 3 (Region2Off=%d HotcacheOff=%d)", tr.Region2Off, tr.HotcacheOff)
					}
					// Corrupt Region 3 WORD_LISTS bytes (located between end of WordDirGroups and HotcacheOff).
					mid := tr.Region2Off + (tr.HotcacheOff-tr.Region2Off)/2
					for off := mid; off < tr.HotcacheOff; off += 16 {
						corrupt[off] ^= 0xFF
					}
				}
				putBytes(t, idxStore, sidecarKey, corrupt)

				metrics := lakeexec.NewMetrics(nil)
				src := &lakeexec.LakeSource{
					Catalog:     &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
					Registry:    reg,
					SourceStore: srcStore,
					IndexStore:  idxStore,
					TableURI:    "s3://src/lake/",
					Metrics:     metrics,
				}
				res, err := exec.RunLake(ctx, src, compilePPL(t, tc.ppl), exec.Options{Workers: 1})
				if err != nil {
					t.Fatalf("expected Tier 2 fallback on %s bit flip, got %v", tc.name, err)
				}
				got := formatResultCanonical(res)
				if !slices.Equal(got, want) {
					t.Fatalf("%s fallback mismatch: got %d rows want %d rows", tc.name, len(got), len(want))
				}
				if c := counterValue(t, metrics.SidecarFallbackTotal, "corrupt"); c < 1 {
					t.Fatalf("%s: expected corrupt fallback counter >= 1, got %v", tc.name, c)
				}
			})
		}
	})

	t.Run("ETag_Drift_Fallback", func(t *testing.T) {
		srcStore, idxStore, reg, _, _, _ := setupLake(t)

		// Overwrite Parquet file with new data (new ETag & size).
		newRows := makeOtelRows(1, 200, baseTime, "")
		newBytes := writeMixedParquetFile(t, newRows, 2)
		putBytes(t, srcStore, "lake/f0.parquet", newBytes)
		want := refCount(t, srcStore)

		metrics := lakeexec.NewMetrics(nil)
		src := &lakeexec.LakeSource{
			Catalog:     &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
			Registry:    reg,
			SourceStore: srcStore,
			IndexStore:  idxStore,
			TableURI:    "s3://src/lake/",
			Metrics:     metrics,
		}
		res, err := exec.RunLake(ctx, src, compilePPL(t, "where match(body, 'timeout') | stats count()"), exec.Options{Workers: 1})
		if err != nil {
			t.Fatalf("ETag drift fallback failed: %v", err)
		}
		if got := res.Value(0, 0).Int; got != want {
			t.Fatalf("ETag drift got %d, want %d", got, want)
		}
		// Sidecar manifest lookup misses new (size, etag) -> missing or etag_drift fallback!
		miss := counterValue(t, metrics.SidecarFallbackTotal, "missing")
		drift := counterValue(t, metrics.SidecarFallbackTotal, "etag_drift")
		if miss+drift < 1 {
			t.Fatalf("expected missing or etag_drift fallback >= 1, got missing=%v drift=%v", miss, drift)
		}

		// Also explicitly test stale registry returning old SourceETag -> must increment etag_drift!
		staleReg := staticRegistry{
			refs: map[string]indexer.SidecarRef{
				"s3://src/lake/f0.parquet": {
					SidecarURI: "s3://idx/p/stale.lxidx",
					SourceETag: "old-etag-1234",
				},
			},
		}
		metrics2 := lakeexec.NewMetrics(nil)
		src2 := &lakeexec.LakeSource{
			Catalog:     &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
			Registry:    staleReg,
			SourceStore: srcStore,
			IndexStore:  idxStore,
			TableURI:    "s3://src/lake/",
			Metrics:     metrics2,
		}
		res2, err := exec.RunLake(ctx, src2, compilePPL(t, "where match(body, 'timeout') | stats count()"), exec.Options{Workers: 1})
		if err != nil {
			t.Fatalf("explicit ETag drift failed: %v", err)
		}
		if got := res2.Value(0, 0).Int; got != want {
			t.Fatalf("explicit ETag drift got %d, want %d", got, want)
		}
		if drift2 := counterValue(t, metrics2.SidecarFallbackTotal, "etag_drift"); drift2 != 1 {
			t.Fatalf("expected etag_drift=1, got %v", drift2)
		}
	})

	t.Run("Truncated_Parquet_Page_Returns_Error_No_Panic", func(t *testing.T) {
		srcStore := objstore.NewMemStore()
		// Corrupt the compressed page payload bytes inside the Parquet file while keeping footer valid.
		corruptPQ := bytes.Clone(pqBytes)
		footerLen := int(binary.LittleEndian.Uint32(corruptPQ[len(corruptPQ)-8 : len(corruptPQ)-4]))
		if len(corruptPQ) > footerLen+64 {
			for i := 16; i < min(len(corruptPQ)-footerLen-16, 256); i++ {
				corruptPQ[i] ^= 0xFF
			}
		}
		putBytes(t, srcStore, "lake/bad.parquet", corruptPQ)

		src := &lakeexec.LakeSource{
			Catalog:         &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
			SourceStore:     srcStore,
			TableURI:        "s3://src/lake/",
			DisableSidecars: true,
			Metrics:         lakeexec.NewMetrics(nil),
		}
		_, err := exec.RunLake(ctx, src, compilePPL(t, "where match(body, 'timeout') | fields _time, body"), exec.Options{Workers: 1})
		if err == nil {
			t.Fatalf("expected error on corrupt/truncated Parquet page, got nil")
		}
	})
}

type staticRegistry struct {
	refs map[string]indexer.SidecarRef
}

func (s staticRegistry) Lookup(_ context.Context, _ []indexer.Task) (map[string]indexer.SidecarRef, error) {
	return s.refs, nil
}
func (s staticRegistry) Publish(_ context.Context, _ indexer.Task, _ indexer.SidecarRef) error {
	return nil
}

func TestLakeSourceRecoversWorkerPanic(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const baseTime = int64(1_700_000_000_000_000_000)

	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	reg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx",
		IndexPrefix:        "p/",
		KeyPrefix:          "p/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for f := range 4 {
		rows := makeOtelRows(f, 200, baseTime, "")
		pqBytes := writeMixedParquetFile(t, rows, f)
		key := fmt.Sprintf("lake/f%d.parquet", f)
		meta := putBytes(t, srcStore, key, pqBytes)
		task := indexer.Task{
			SourceURI:  "s3://src/" + key,
			SourceSize: meta.Size,
			SourceETag: meta.ETag,
		}
		res, berr := indexer.BuildSidecar(ctx, srcStore, idxStore, task, indexer.BuildOptions{
			IndexBucket:      "idx",
			IndexPrefix:      "p/",
			IndexKeyPrefix:   "p/",
			Registry:         reg,
			VBlockRows:       4096,
			MaxOverheadRatio: 10.0,
		})
		if berr != nil {
			t.Fatal(berr)
		}
		if err := reg.Publish(ctx, task, res.Ref); err != nil {
			t.Fatal(err)
		}
	}
	if err := reg.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	plan := compilePPL(t, "where match(body, 'timeout') | fields _time, body")

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("planning_workers_%d", workers), func(t *testing.T) {
			faultIdx := objstore.NewFaultStore(idxStore)
			var sidecarReads atomic.Int32
			faultIdx.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
				if op == objstore.OpGetRange && strings.HasSuffix(key, ".lxidx") && sidecarReads.Add(1) == 2 {
					panic("synthetic planning panic")
				}

				return objstore.FaultAction{}
			})
			src := &lakeexec.LakeSource{
				Catalog:     &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
				Registry:    reg,
				SourceStore: srcStore,
				IndexStore:  faultIdx,
				TableURI:    "s3://src/lake/",
				Metrics:     lakeexec.NewMetrics(nil),
			}
			_, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: workers})
			pe, ok := errors.AsType[*panicerr.Error](err)
			if !ok {
				t.Fatalf("workers=%d: got err=%T (%v), want *panicerr.Error", workers, err, err)
			}
			if pe.Value != "synthetic planning panic" {
				t.Fatalf("workers=%d: got panic value=%v, want synthetic planning panic", workers, pe.Value)
			}
		})

		t.Run(fmt.Sprintf("scanning_tier1_workers_%d", workers), func(t *testing.T) {
			faultSrc := objstore.NewFaultStore(srcStore)
			var pqReads atomic.Int32
			faultSrc.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
				if op == objstore.OpGetRange && pqReads.Add(1) == 2 {
					panic("synthetic tier1 scan panic")
				}

				return objstore.FaultAction{}
			})
			src := &lakeexec.LakeSource{
				Catalog:     &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
				Registry:    reg,
				SourceStore: faultSrc,
				IndexStore:  idxStore,
				TableURI:    "s3://src/lake/",
				Metrics:     lakeexec.NewMetrics(nil),
			}
			_, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: workers})
			pe, ok := errors.AsType[*panicerr.Error](err)
			if !ok {
				t.Fatalf("workers=%d: got err=%T (%v), want *panicerr.Error", workers, err, err)
			}
			if pe.Value != "synthetic tier1 scan panic" {
				t.Fatalf("workers=%d: got panic value=%v, want synthetic tier1 scan panic", workers, pe.Value)
			}
		})

		t.Run(fmt.Sprintf("scanning_tier2_workers_%d", workers), func(t *testing.T) {
			faultSrc := objstore.NewFaultStore(srcStore)
			var pqReads atomic.Int32
			faultSrc.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
				if op == objstore.OpGetRange && pqReads.Add(1) == 3 {
					panic("synthetic tier2 scan panic")
				}

				return objstore.FaultAction{}
			})
			src := &lakeexec.LakeSource{
				Catalog:         &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
				SourceStore:     faultSrc,
				TableURI:        "s3://src/lake/",
				DisableSidecars: true,
				Metrics:         lakeexec.NewMetrics(nil),
			}
			_, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: workers})
			pe, ok := errors.AsType[*panicerr.Error](err)
			if !ok {
				t.Fatalf("workers=%d: got err=%T (%v), want *panicerr.Error", workers, err, err)
			}
			if pe.Value != "synthetic tier2 scan panic" {
				t.Fatalf("workers=%d: got panic value=%v, want synthetic tier2 scan panic", workers, pe.Value)
			}
		})

		t.Run(fmt.Sprintf("run_parallel_callback_workers_%d", workers), func(t *testing.T) {
			src := &lakeexec.LakeSource{
				Catalog:     &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "src"},
				Registry:    reg,
				SourceStore: srcStore,
				IndexStore:  idxStore,
				TableURI:    "s3://src/lake/",
				Metrics:     lakeexec.NewMetrics(nil),
			}
			var batches atomic.Int32
			_, err := src.RunParallel(ctx, exec.LakePlan{
				MinTime:     math.MinInt64,
				MaxTime:     math.MaxInt64,
				ProjectCols: []string{"body"},
			}, exec.Options{Workers: workers}, workers, func(_ int, _ *exec.LakeBatch) error {
				if batches.Add(1) == 2 {
					panic("synthetic parallel callback panic")
				}

				return nil
			})
			pe, ok := errors.AsType[*panicerr.Error](err)
			if !ok {
				t.Fatalf("workers=%d: got err=%T (%v), want *panicerr.Error", workers, err, err)
			}
			if pe.Value != "synthetic parallel callback panic" {
				t.Fatalf("workers=%d: got panic value=%v, want synthetic parallel callback panic", workers, pe.Value)
			}
		})
	}
}
