package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildBenchManifestTable(b *testing.B, numManifests int) (*objstore.MemStore, *TableSnapshot, LoadOptions) {
	b.Helper()
	store := objstore.NewMemStore()
	put := func(key string, data []byte) {
		if _, err := store.Put(context.Background(), key, bytes.NewReader(data), objstore.PutOptions{ContentLength: int64(len(data))}); err != nil {
			b.Fatalf("put %q: %v", key, err)
		}
	}

	manifestSchema := `{
		"type":"record","name":"manifest_entry","fields":[
			{"name":"status","type":"int"},
			{"name":"sequence_number","type":["null","long"]},
			{"name":"data_file","type":{"type":"record","name":"r2","fields":[
				{"name":"content","type":"int"},
				{"name":"file_path","type":"string"},
				{"name":"file_format","type":"string"},
				{"name":"partition","type":{"type":"record","name":"r102","fields":[
					{"name":"ts_day","type":["null","int"]}
				]}},
				{"name":"record_count","type":"long"},
				{"name":"file_size_in_bytes","type":"long"},
				{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k125","fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}]},
				{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k128","fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}]}
			]}}
		]
	}`
	manifestListSchema := `{
		"type":"record","name":"manifest_file","fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"manifest_length","type":"long"},
			{"name":"partition_spec_id","type":"int"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"},
			{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[
				{"name":"contains_null","type":"boolean"},
				{"name":"contains_nan","type":["null","boolean"]},
				{"name":"lower_bound","type":["null","bytes"]},
				{"name":"upper_bound","type":["null","bytes"]}
			]}}]}
		]
	}`

	baseDay := int32(20000)
	mlRecs := make([]map[string]any, 0, numManifests)
	for i := range numManifests {
		dayVal := baseDay + int32(i)
		var dayLE [4]byte
		binary.LittleEndian.PutUint32(dayLE[:], uint32(dayVal))
		var idLo, idHi [8]byte
		binary.LittleEndian.PutUint64(idLo[:], uint64(i*10000))
		binary.LittleEndian.PutUint64(idHi[:], uint64(i*10000+9999))

		mPath := fmt.Sprintf("tbl/metadata/m-%03d.avro", i)
		mBytes, err := encodeAvroOCF(manifestSchema, "deflate", []map[string]any{
			{
				"status":          int32(1),
				"sequence_number": int64(1),
				"data_file": map[string]any{
					"content":            int32(0),
					"file_path":          fmt.Sprintf("s3://lake/tbl/data/part-%03d.parquet", i),
					"file_format":        "PARQUET",
					"partition":          map[string]any{"ts_day": dayVal},
					"record_count":       int64(10000),
					"file_size_in_bytes": int64(1 << 20),
					"lower_bounds":       []any{map[string]any{"key": int32(2), "value": idLo[:]}},
					"upper_bounds":       []any{map[string]any{"key": int32(2), "value": idHi[:]}},
				},
			},
		})
		if err != nil {
			b.Fatalf("encode manifest %d: %v", i, err)
		}
		put(mPath, mBytes)
		mlRecs = append(mlRecs, map[string]any{
			"manifest_path":     "s3://lake/" + mPath,
			"manifest_length":   int64(len(mBytes)),
			"partition_spec_id": int32(0),
			"content":           int32(0),
			"sequence_number":   int64(1),
			"partitions": []any{
				map[string]any{"contains_null": false, "contains_nan": false, "lower_bound": dayLE[:], "upper_bound": dayLE[:]},
			},
		})
	}
	mlBytes, err := encodeAvroOCF(manifestListSchema, "deflate", mlRecs)
	if err != nil {
		b.Fatalf("encode manifest list: %v", err)
	}
	put("tbl/metadata/snap-1.avro", mlBytes)

	metaRaw, _ := json.Marshal(map[string]any{
		"format-version":      2,
		"table-uuid":          "bench-uuid",
		"location":            "s3://lake/tbl",
		"current-schema-id":   0,
		"current-snapshot-id": 1,
		"default-spec-id":     0,
		"schemas": []map[string]any{{
			"schema-id": 0,
			"type":      "struct",
			"fields": []map[string]any{
				{"id": 1, "name": "ts", "required": true, "type": "timestamptz"},
				{"id": 2, "name": "user_id", "required": true, "type": "long"},
			},
		}},
		"partition-specs": []map[string]any{{
			"spec-id": 0,
			"fields": []map[string]any{
				{"source-id": 1, "field-id": 1000, "name": "ts_day", "transform": "day"},
			},
		}},
		"snapshots": []map[string]any{{
			"snapshot-id":     1,
			"sequence-number": 1,
			"schema-id":       0,
			"manifest-list":   "s3://lake/tbl/metadata/snap-1.avro",
		}},
	})
	snap, err := ParseTableMetadata(metaRaw, "s3://lake/tbl/metadata/v1.metadata.json", 1)
	if err != nil {
		b.Fatalf("ParseTableMetadata: %v", err)
	}

	targetStart := time.Unix(int64(baseDay+50)*86400, 0).UTC()
	opts := LoadOptions{
		MinTime:    targetStart.UnixNano(),
		MaxTime:    targetStart.Add(24*time.Hour - time.Nanosecond).UnixNano(),
		HasMinTime: true,
		HasMaxTime: true,
		Predicate: []ir.Expr{
			&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "user_id"}, R: &ir.Literal{V: int64(500123)}},
		},
	}

	return store, snap, opts
}

func BenchmarkPlanScan100ManifestsCold(b *testing.B) {
	store, snap, opts := buildBenchManifestTable(b, 100)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tasks, _, err := PlanScan(ctx, snap, store, "lake", "", nil, opts)
		if err != nil || len(tasks) != 1 {
			b.Fatalf("PlanScan: tasks=%d err=%v", len(tasks), err)
		}
	}
}

func BenchmarkPlanScan100ManifestsWarmCache(b *testing.B) {
	store, snap, opts := buildBenchManifestTable(b, 100)
	l1, _ := cache.NewL1(cache.L1Config{MaxBytes: 8 << 20})
	defer l1.Close()
	mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, l1, nil)
	ctx := context.Background()
	if _, _, err := PlanScan(ctx, snap, store, "lake", "", mc, opts); err != nil {
		b.Fatalf("warmup: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tasks, _, err := PlanScan(ctx, snap, store, "lake", "", mc, opts)
		if err != nil || len(tasks) != 1 {
			b.Fatalf("PlanScan warm: tasks=%d err=%v", len(tasks), err)
		}
	}
}

func BenchmarkParseDeletionVectorV1_5PctOf1M(b *testing.B) {
	bm := roaring64.New()
	for i := uint64(0); i < 1_000_000; i += 20 {
		bm.Add(i)
	}
	blob, err := EncodeDeletionVectorV1(bm)
	if err != nil {
		b.Fatalf("EncodeDeletionVectorV1: %v", err)
	}
	b.SetBytes(int64(len(blob)))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		got, err := ParseDeletionVectorV1(blob)
		if err != nil || got.GetCardinality() != 50_000 {
			b.Fatalf("ParseDeletionVectorV1: err=%v", err)
		}
	}
}

func BenchmarkEqualityDeleteMatchesRow(b *testing.B) {
	ctx := context.Background()
	vs := exec.NewValueSet(nil, "bench")
	defer vs.Release()

	// Populate 10,000 deleted int64 keys.
	var k [9]byte
	k[0] = 2
	for i := int64(0); i < 10_000; i++ {
		binary.LittleEndian.PutUint64(k[1:], uint64(i*20))
		if err := vs.AddBytes(k[:]); err != nil {
			b.Fatalf("AddBytes: %v", err)
		}
	}
	if err := vs.Freeze(ctx); err != nil {
		b.Fatalf("Freeze: %v", err)
	}
	flt := &EqualityDeleteFilter{SequenceNumber: 2, FieldIDs: []int32{1}, Values: vs}

	const nRows = 4096
	ints := make([]int64, nRows)
	for i := range ints {
		ints[i] = int64(i)
	}
	col := vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: nRows, Ints: ints}
	cols := []*vec.Column{&col}
	var scratch []byte

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		hits := 0
		for r := range nRows {
			var matched bool
			matched, scratch = flt.MatchesRow(cols, r, scratch)
			if matched {
				hits++
			}
		}
		if hits == 0 {
			b.Fatal("expected hits > 0")
		}
	}
}

func BenchmarkLoadDeletionVector_SmallPackedCold(b *testing.B) {
	ctx := context.Background()
	store := objstore.NewMemStore()
	bm1, bm2 := roaring64.New(), roaring64.New()
	bm1.AddMany([]uint64{0, 1, 599, 600, 1199})
	bm2.AddMany([]uint64{0, 2, 600, 701, 1199})
	raw, offs, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://lake/a.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm1},
		{ReferencedDataFile: "s3://lake/b.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm2},
	})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := store.Put(ctx, "dvs/packed.puffin", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))}); err != nil {
		b.Fatal(err)
	}
	dv := &DeletionVectorRef{
		FilePath:               "s3://lake/dvs/packed.puffin",
		FileSizeBytes:          int64(len(raw)),
		ContentOffset:          offs[0][0],
		ContentSizeInBytes:     offs[0][1],
		Cardinality:            5,
		ReferencedDataFile:     "s3://lake/a.parquet",
		DataFileRecordCount:    1200,
		HasDataFileRecordCount: true,
	}
	b.ReportAllocs()
	for b.Loop() {
		got, err := LoadDeletionVector(ctx, store, "lake", "", nil, dv, nil)
		if err != nil || got.GetCardinality() != 5 {
			b.Fatalf("LoadDeletionVector: err=%v", err)
		}
	}
}

func BenchmarkLoadDeletionVector_WarmCache(b *testing.B) {
	ctx := context.Background()
	store := objstore.NewMemStore()
	bm := roaring64.New()
	for i := uint64(0); i < 100_000; i += 20 {
		bm.Add(i)
	}
	raw, offs, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://lake/a.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm},
	})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := store.Put(ctx, "dvs/warm.puffin", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))}); err != nil {
		b.Fatal(err)
	}
	mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil)
	dv := &DeletionVectorRef{
		FilePath:               "s3://lake/dvs/warm.puffin",
		FileSizeBytes:          int64(len(raw)),
		ContentOffset:          offs[0][0],
		ContentSizeInBytes:     offs[0][1],
		Cardinality:            5000,
		ReferencedDataFile:     "s3://lake/a.parquet",
		DataFileRecordCount:    100_000,
		HasDataFileRecordCount: true,
	}
	if _, err := LoadDeletionVector(ctx, store, "lake", "", mc, dv, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		got, err := LoadDeletionVector(ctx, store, "lake", "", mc, dv, nil)
		if err != nil || got.GetCardinality() != 5000 {
			b.Fatalf("LoadDeletionVector warm: err=%v", err)
		}
	}
}
