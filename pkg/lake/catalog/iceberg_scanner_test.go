package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/big"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/goaring/goaring64"
	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// countingStore wraps an objstore.Store to count Get/GetRange/Head/List calls.
type countingStore struct {
	objstore.Store
	gets      atomic.Int64
	getRanges atomic.Int64
	heads     atomic.Int64
	lists     atomic.Int64
}

func (c *countingStore) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	c.getRanges.Add(1)

	return c.Store.GetRange(ctx, key, r, dst, opts)
}

func (c *countingStore) Get(ctx context.Context, key string, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	c.gets.Add(1)
	if og, ok := c.Store.(objstore.ObjectGetter); ok {
		return og.Get(ctx, key, opts)
	}

	return objstore.GetObject(ctx, c.Store, key, opts)
}

func (c *countingStore) Head(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	c.heads.Add(1)

	return c.Store.Head(ctx, key)
}

func (c *countingStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectMeta) error) error {
	c.lists.Add(1)

	return c.Store.List(ctx, prefix, fn)
}

func TestAvroOCFSnappyCodecAndCorruptCRC(t *testing.T) {
	t.Parallel()
	schema := `{
		"type":"record","name":"manifest_file","fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"}
		]
	}`
	recs := []map[string]any{
		{"manifest_path": "s3://b/m1.avro", "content": int32(0), "sequence_number": int64(7)},
		{"manifest_path": "s3://b/m2.avro", "content": int32(1), "sequence_number": int64(8)},
	}
	raw, err := encodeAvroOCF(schema, "snappy", recs)
	if err != nil {
		t.Fatalf("encode snappy: %v", err)
	}
	_, decoded, err := decodeAvroOCF(raw)
	if err != nil {
		t.Fatalf("decode snappy: %v", err)
	}
	if len(decoded) != 2 || decoded[0]["manifest_path"] != "s3://b/m1.avro" || decoded[1]["sequence_number"] != int64(8) {
		t.Fatalf("snappy mismatch: %+v", decoded)
	}

	// Corrupt last byte of CRC32 (just before trailing 16-byte sync marker).
	corrupt := bytes.Clone(raw)
	corrupt[len(corrupt)-17] ^= 0xFF
	if _, _, err := decodeAvroOCF(corrupt); err == nil || !strings.Contains(err.Error(), "crc32") {
		t.Fatalf("expected snappy crc32 error, got %v", err)
	}
}

func TestIcebergAppendixBMurmur3AndTransforms(t *testing.T) {
	t.Parallel()

	// Official Apache Iceberg Spec Appendix B hash test vectors.
	assertHash := func(name, srcType string, v iceVal, want int32) {
		t.Helper()
		b, ok := encodeForBucketHash(srcType, v)
		if !ok {
			t.Fatalf("%s: encodeForBucketHash failed", name)
		}
		if got := Murmur3Hash32(b); got != want {
			t.Fatalf("%s: Murmur3Hash32 = %d, want %d", name, got, want)
		}
	}

	assertHash("int(34)", "int", iceVal{kind: ivInt, i: 34}, 2017239379)
	assertHash("long(34)", "long", iceVal{kind: ivInt, i: 34}, 2017239379)
	assertHash("date(2017-11-16)", "date", iceVal{kind: ivInt, i: 17486}, -653330422)
	assertHash("timestamp(2017-11-16T22:31:08)", "timestamp", iceVal{kind: ivInt, i: 1510871468000000}, -2047944441)
	assertHash("string(iceberg)", "string", iceVal{kind: ivString, s: "iceberg"}, 1210000089)
	assertHash("decimal(14.20)", "decimal(4, 2)", iceVal{kind: ivDecimal, dec: big.NewInt(1420), scale: 2}, -500754589)

	// Verify bucket[16] outputs.
	pfBucket := PartitionField{Kind: TransformBucket, Arg: 16}
	if tv, ok := ApplyPartitionTransform(pfBucket, "int", iceVal{kind: ivInt, i: 34}); !ok || tv.i != 3 {
		t.Fatalf("bucket[16](34) = (%v, %v), want 3", tv, ok)
	}
	if tv, ok := ApplyPartitionTransform(pfBucket, "string", iceVal{kind: ivString, s: "iceberg"}); !ok || tv.i != 9 {
		t.Fatalf("bucket[16](iceberg) = (%v, %v), want 9", tv, ok)
	}

	// Verify truncate[4] on int, negative int, and UTF-8 string.
	pfTrunc := PartitionField{Kind: TransformTruncate, Arg: 4}
	if tv, ok := ApplyPartitionTransform(pfTrunc, "int", iceVal{kind: ivInt, i: 11}); !ok || tv.i != 8 {
		t.Fatalf("truncate[4](11) = %v", tv)
	}
	if tv, ok := ApplyPartitionTransform(pfTrunc, "int", iceVal{kind: ivInt, i: -1}); !ok || tv.i != -4 {
		t.Fatalf("truncate[4](-1) = %v, want -4", tv)
	}
	if tv, ok := ApplyPartitionTransform(pfTrunc, "string", iceVal{kind: ivString, s: "iceberg"}); !ok || tv.s != "iceb" {
		t.Fatalf("truncate[4](iceberg) = %v, want iceb", tv)
	}

	// Verify year, month, day, hour transforms.
	ts := time.Date(2026, 3, 15, 14, 30, 0, 0, time.UTC)
	tsMicros := iceVal{kind: ivInt, i: ts.UnixMicro()}
	if tv, ok := ApplyPartitionTransform(PartitionField{Kind: TransformYear}, "timestamp", tsMicros); !ok || tv.i != 56 {
		t.Fatalf("year(2026-03-15) = %v, want 56", tv)
	}
	if tv, ok := ApplyPartitionTransform(PartitionField{Kind: TransformMonth}, "timestamp", tsMicros); !ok || tv.i != 56*12+2 {
		t.Fatalf("month(2026-03-15) = %v, want %d", tv, 56*12+2)
	}
	wantDays := ts.Unix() / 86400
	if tv, ok := ApplyPartitionTransform(PartitionField{Kind: TransformDay}, "timestamp", tsMicros); !ok || tv.i != wantDays {
		t.Fatalf("day(2026-03-15) = %v, want %d", tv, wantDays)
	}
	wantHours := ts.Unix() / 3600
	if tv, ok := ApplyPartitionTransform(PartitionField{Kind: TransformHour}, "timestamp", tsMicros); !ok || tv.i != wantHours {
		t.Fatalf("hour(2026-03-15T14:30) = %v, want %d", tv, wantHours)
	}
}

func TestTwoTierManifestPruningAndZeroWarmMetadataGETs(t *testing.T) {
	t.Parallel()
	rawStore := objstore.NewMemStore()
	store := &countingStore{Store: rawStore}
	bucket := "lake"

	// Build a 100-manifest, 100-file Iceberg v2 table partitioned by day(ts),
	// bucket[16](user_id), truncate[4](region), identity(env).
	manifestSchema := `{
		"type":"record","name":"manifest_entry","fields":[
			{"name":"status","type":"int"},
			{"name":"sequence_number","type":["null","long"]},
			{"name":"data_file","type":{"type":"record","name":"r2","fields":[
				{"name":"content","type":"int"},
				{"name":"file_path","type":"string"},
				{"name":"file_format","type":"string"},
				{"name":"partition","type":{"type":"record","name":"r102","fields":[
					{"name":"ts_day","type":["null","int"]},
					{"name":"user_bucket","type":["null","int"]},
					{"name":"region_trunc","type":["null","string"]},
					{"name":"env","type":["null","string"]}
				]}},
				{"name":"record_count","type":"long"},
				{"name":"file_size_in_bytes","type":"long"},
				{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]},
				{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k120","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]},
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

	baseDay := int32(20000) // 2024-10-04
	var mlRecs []map[string]any
	for i := range 100 {
		dayVal := baseDay + int32(i)
		bucketVal := int32(i % 16)
		regionTrunc := fmt.Sprintf("eu%02d", i%10)
		envVal := "prod"
		if i%2 == 1 {
			envVal = "staging"
		}
		var dayLE [4]byte
		binary.LittleEndian.PutUint32(dayLE[:], uint32(dayVal))
		var bktLE [4]byte
		binary.LittleEndian.PutUint32(bktLE[:], uint32(bucketVal))
		var idLoLE, idHiLE [8]byte
		binary.LittleEndian.PutUint64(idLoLE[:], uint64(i*1000))
		binary.LittleEndian.PutUint64(idHiLE[:], uint64(i*1000+999))

		mPath := fmt.Sprintf("tbl/metadata/m-%03d.avro", i)
		mBytes, err := encodeAvroOCF(manifestSchema, "snappy", []map[string]any{
			{
				"status":          int32(1),
				"sequence_number": int64(1),
				"data_file": map[string]any{
					"content":            int32(0),
					"file_path":          fmt.Sprintf("s3://lake/tbl/data/part-%03d.parquet", i),
					"file_format":        "PARQUET",
					"partition":          map[string]any{"ts_day": dayVal, "user_bucket": bucketVal, "region_trunc": regionTrunc, "env": envVal},
					"record_count":       int64(1000),
					"file_size_in_bytes": int64(4096),
					"value_counts":       []any{map[string]any{"key": int32(2), "value": int64(1000)}},
					"null_value_counts":  []any{map[string]any{"key": int32(2), "value": int64(0)}},
					"lower_bounds":       []any{map[string]any{"key": int32(2), "value": idLoLE[:]}},
					"upper_bounds":       []any{map[string]any{"key": int32(2), "value": idHiLE[:]}},
				},
			},
		})
		if err != nil {
			t.Fatalf("encode manifest %d: %v", i, err)
		}
		putMemBytes(t, rawStore, mPath, mBytes)

		mlRecs = append(mlRecs, map[string]any{
			"manifest_path":     "s3://lake/" + mPath,
			"manifest_length":   int64(len(mBytes)),
			"partition_spec_id": int32(0),
			"content":           int32(0),
			"sequence_number":   int64(1),
			"partitions": []any{
				map[string]any{"contains_null": false, "contains_nan": false, "lower_bound": dayLE[:], "upper_bound": dayLE[:]},
				map[string]any{"contains_null": false, "contains_nan": false, "lower_bound": bktLE[:], "upper_bound": bktLE[:]},
				map[string]any{"contains_null": false, "contains_nan": false, "lower_bound": []byte(regionTrunc), "upper_bound": []byte(regionTrunc)},
				map[string]any{"contains_null": false, "contains_nan": false, "lower_bound": []byte(envVal), "upper_bound": []byte(envVal)},
			},
		})
	}
	mlBytes, err := encodeAvroOCF(manifestListSchema, "deflate", mlRecs)
	if err != nil {
		t.Fatalf("encode manifest list: %v", err)
	}
	putMemBytes(t, rawStore, "tbl/metadata/snap-1.avro", mlBytes)

	metaDoc := map[string]any{
		"format-version":      2,
		"table-uuid":          "prune-uuid",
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
				{"id": 3, "name": "region", "required": false, "type": "string"},
				{"id": 4, "name": "env", "required": false, "type": "string"},
			},
		}},
		"partition-specs": []map[string]any{{
			"spec-id": 0,
			"fields": []map[string]any{
				{"source-id": 1, "field-id": 1000, "name": "ts_day", "transform": "day"},
				{"source-id": 2, "field-id": 1001, "name": "user_bucket", "transform": "bucket[16]"},
				{"source-id": 3, "field-id": 1002, "name": "region_trunc", "transform": "truncate[4]"},
				{"source-id": 4, "field-id": 1003, "name": "env", "transform": "identity"},
			},
		}},
		"snapshots": []map[string]any{{
			"snapshot-id":     1,
			"sequence-number": 1,
			"schema-id":       0,
			"manifest-list":   "s3://lake/tbl/metadata/snap-1.avro",
		}},
	}
	metaRaw, _ := json.Marshal(metaDoc)
	putMemBytes(t, rawStore, "tbl/metadata/00001-abc.metadata.json", metaRaw)

	// Setup L1 + NVMe + MetadataCache.
	l1, err := cache.NewL1(cache.L1Config{MaxBytes: 8 << 20})
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer l1.Close()
	l2, err := cache.OpenNVMe(cache.NVMeConfig{Dir: t.TempDir(), DiskBytes: 128 << 20})
	if err != nil {
		t.Fatalf("OpenNVMe: %v", err)
	}
	defer l2.Close()

	mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, l1, l2)
	direct := &DirectS3Catalog{Store: store, Bucket: bucket, Cache: mc}

	// Query targeting day baseDay+42 -> should skip 99/100 manifests (99% >= 95% gate!).
	targetStart := time.Unix(int64(baseDay+42)*86400, 0).UTC()
	targetEnd := targetStart.Add(24*time.Hour - time.Nanosecond)
	loadOpts := LoadOptions{
		MinTime:    targetStart.UnixNano(),
		MaxTime:    targetEnd.UnixNano(),
		HasMinTime: true,
		HasMaxTime: true,
		Predicate: []ir.Expr{
			&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "env"}, R: &ir.Literal{V: "prod"}},
		},
	}

	// Cold run (version-hint 404 -> ListObjectsV2 -> metadata.json -> snap-1.avro -> 1 surviving manifest!).
	snap, err := direct.LoadTable(context.Background(), TableIdent{Location: "s3://lake/tbl"}, loadOpts)
	if err != nil {
		t.Fatalf("LoadTable cold: %v", err)
	}
	tasks, stats, err := PlanScan(context.Background(), snap, store, bucket, "", mc, loadOpts)
	if err != nil {
		t.Fatalf("PlanScan cold: %v", err)
	}
	if len(tasks) != 1 || tasks[0].DataFilePath != "s3://lake/tbl/data/part-042.parquet" {
		t.Fatalf("expected only part-042, got %+v", tasks)
	}
	if stats.ManifestsTotal != 100 || stats.ManifestsPruned != 99 {
		t.Fatalf("expected 99/100 manifests pruned (Tier 1), got %+v", stats)
	}

	// Warm run against the same snapshot (using same MetadataCache -> 0 metadata S3 GETs!).
	getsBefore := store.gets.Load() + store.getRanges.Load()
	tasksWarm, statsWarm, err := PlanScan(context.Background(), snap, store, bucket, "", mc, loadOpts)
	if err != nil {
		t.Fatalf("PlanScan warm: %v", err)
	}
	getsAfter := store.gets.Load() + store.getRanges.Load()
	if len(tasksWarm) != 1 || getsAfter != getsBefore {
		t.Fatalf("warm PlanScan incurred %d S3 GETs (want 0), stats=%+v", getsAfter-getsBefore, statsWarm)
	}

	// Simulate cold RAM LRU (fresh MetadataCache) backed by warm NVMe L2 -> STILL 0 S3 GETs!
	mcColdRAM := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, l2)
	getsBefore = store.gets.Load() + store.getRanges.Load()
	tasksNVMe, _, err := PlanScan(context.Background(), snap, store, bucket, "", mcColdRAM, loadOpts)
	if err != nil {
		t.Fatalf("PlanScan warm NVMe: %v", err)
	}
	getsAfter = store.gets.Load() + store.getRanges.Load()
	if len(tasksNVMe) != 1 || getsAfter != getsBefore {
		t.Fatalf("warm NVMe PlanScan incurred %d S3 GETs (want 0)", getsAfter-getsBefore)
	}

	// Verify Tier 1 bucket[16] pruning on equality (different bucket -> all 100 manifests pruned!).
	optsBucketMiss := loadOpts
	optsBucketMiss.Predicate = append(append([]ir.Expr(nil), loadOpts.Predicate...), &ir.Binary{
		Op: ir.OpEq, L: &ir.FieldRef{Name: "user_id"}, R: &ir.Literal{V: int64(999999)},
	})
	tasksBktMiss, statsBktMiss, err := PlanScan(context.Background(), snap, store, bucket, "", mc, optsBucketMiss)
	if err != nil {
		t.Fatalf("PlanScan bucket miss: %v", err)
	}
	if len(tasksBktMiss) != 0 || statsBktMiss.ManifestsPruned != 100 {
		t.Fatalf("expected Tier 1 bucket[16] prune (100/100 manifests), got tasks=%d stats=%+v", len(tasksBktMiss), statsBktMiss)
	}

	// Verify Tier 2 column-bound pruning: range predicate `user_id >= 999999`
	// cannot be pruned by bucket[16] at Tier 1, so part-042 survives Tier 1
	// and is pruned at Tier 2 via upper_bounds[2]=42999!
	optsTier2Miss := loadOpts
	optsTier2Miss.Predicate = append(append([]ir.Expr(nil), loadOpts.Predicate...), &ir.Binary{
		Op: ir.OpGe, L: &ir.FieldRef{Name: "user_id"}, R: &ir.Literal{V: int64(999999)},
	})
	tasksMiss, statsMiss, err := PlanScan(context.Background(), snap, store, bucket, "", mc, optsTier2Miss)
	if err != nil {
		t.Fatalf("PlanScan Tier 2 miss: %v", err)
	}
	if len(tasksMiss) != 0 || statsMiss.ManifestsPruned != 99 || statsMiss.DataFilesPruned != 1 {
		t.Fatalf("expected Tier 2 column-bound prune, got tasks=%d stats=%+v", len(tasksMiss), statsMiss)
	}
}

func TestPuffinMultiDVPackedRangedGETAndCache(t *testing.T) {
	t.Parallel()
	rawStore := objstore.NewMemStore()
	store := &countingStore{Store: rawStore}

	bm1 := goaring64.Of(1, 10, 100)
	bm2 := goaring64.Of(2, 20, 200, 2000)

	puffinBytes, offs, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://lake/d1.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm1},
		{ReferencedDataFile: "s3://lake/d2.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm2},
	})
	if err != nil {
		t.Fatalf("EncodePuffinDeletionVectors: %v", err)
	}
	putMemBytes(t, rawStore, "dvs/packed.puffin", puffinBytes)

	l1, _ := cache.NewL1(cache.L1Config{MaxBytes: 4 << 20})
	defer l1.Close()
	mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, l1, nil)

	dv2 := &DeletionVectorRef{
		FilePath:           "s3://lake/dvs/packed.puffin",
		ContentOffset:      offs[1][0],
		ContentSizeInBytes: offs[1][1],
		Cardinality:        4,
		SequenceNumber:     2,
		ReferencedDataFile: "s3://lake/d2.parquet",
	}
	got, err := LoadDeletionVector(context.Background(), store, "lake", "", mc, dv2, nil)
	if err != nil {
		t.Fatalf("LoadDeletionVector: %v", err)
	}
	if !got.Equal(bm2) {
		t.Fatalf("DV2 bitmap mismatch: got %v want %v", got, bm2)
	}
	if store.getRanges.Load() != 1 || store.gets.Load() != 0 {
		t.Fatalf("expected exactly 1 ranged GET and 0 full GETs, got ranges=%d gets=%d", store.getRanges.Load(), store.gets.Load())
	}

	// Second load hits cache -> 0 S3 calls.
	got2, err := LoadDeletionVector(context.Background(), store, "lake", "", mc, dv2, nil)
	if err != nil || !got2.Equal(bm2) {
		t.Fatalf("cached LoadDeletionVector failed: err=%v", err)
	}
	if store.getRanges.Load() != 1 {
		t.Fatalf("expected 0 extra S3 ranged GETs on cache hit, got %d", store.getRanges.Load())
	}

	// Corrupt CRC inside packed Puffin blob -> must reject with ErrInvalidDeletionVector.
	corrupt := bytes.Clone(puffinBytes)
	corrupt[offs[0][0]+10] ^= 0x55
	putMemBytes(t, rawStore, "dvs/corrupt.puffin", corrupt)
	_, err = LoadDeletionVector(context.Background(), store, "lake", "", nil, &DeletionVectorRef{
		FilePath:           "s3://lake/dvs/corrupt.puffin",
		ContentOffset:      offs[0][0],
		ContentSizeInBytes: offs[0][1],
		Cardinality:        3,
		ReferencedDataFile: "s3://lake/d1.parquet",
	}, nil)
	if !errors.Is(err, ErrInvalidDeletionVector) {
		t.Fatalf("expected ErrInvalidDeletionVector, got %v", err)
	}
}

func TestEqualityDeleteValueSetCompositeAndNulls(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemStore()

	type eqRow struct {
		ID  int64   `parquet:"id"`
		Env *string `parquet:"env"`
	}
	eqSchema := parquet.NewSchema("eq", parquet.Group{
		"id":  parquet.FieldID(parquet.Int(64), 1),
		"env": parquet.Optional(parquet.FieldID(parquet.String(), 2)),
	})
	prod := "prod"
	raw := writeTestParquetBytes(t, []eqRow{
		{ID: 10, Env: &prod},
		{ID: 20, Env: nil},
	}, eqSchema)
	putMemBytes(t, store, "del/eq1.parquet", raw)

	tasks := []FileScanTask{{
		DataFilePath:   "s3://lake/data/f1.parquet",
		SequenceNumber: 1,
		EqDeleteFiles: []DeleteFileRef{{
			FilePath:       "s3://lake/del/eq1.parquet",
			SequenceNumber: 2,
			Content:        icebergFileContentEqDeletes,
			EqualityIDs:    []int32{1, 2},
		}},
	}}

	byFile, release, err := LoadEqualityDeletes(context.Background(), store, "lake", "", nil, tasks, nil)
	if err != nil {
		t.Fatalf("LoadEqualityDeletes: %v", err)
	}
	defer release()

	flts := byFile["s3://lake/data/f1.parquet"]
	if len(flts) != 1 {
		t.Fatalf("expected 1 equality filter, got %d", len(flts))
	}

	// Build 3 test rows: (10,"prod") -> match, (20,NULL) -> match, (20,"prod") -> no match.
	idCol := vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: 3, Ints: []int64{10, 20, 20}}
	envValid := make(vec.Bitmap, 1)
	envValid.Set(0)
	envValid.Set(2)
	envCol := vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Flat,
		Rows:    3,
		Valid:   envValid,
		Data:    []byte("prodprod"),
		Offsets: []uint32{0, 4, 4, 8},
	}

	var scratch []byte
	var m0, m1, m2 bool
	m0, scratch = flts[0].MatchesRow([]*vec.Column{&idCol, &envCol}, 0, scratch)
	m1, scratch = flts[0].MatchesRow([]*vec.Column{&idCol, &envCol}, 1, scratch)
	m2, _ = flts[0].MatchesRow([]*vec.Column{&idCol, &envCol}, 2, scratch)
	if !m0 || !m1 || m2 {
		t.Fatalf("unexpected equality match results: row0=%v row1(NULL)=%v row2=%v (want true, true, false)", m0, m1, m2)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonHTTPResponse(status int, body any) *http.Response {
	b, _ := json.Marshal(body)

	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(b)),
	}
}

func TestRESTCatalogConfigOAuth2AndVendedCredentials(t *testing.T) {
	t.Parallel()

	var tokenCalls atomic.Int32
	var configCalls atomic.Int32
	var tableCalls atomic.Int32

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/oauth/tokens":
				n := tokenCalls.Add(1)
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"access_token": fmt.Sprintf("tok-%d", n),
					"token_type":   "bearer",
					"expires_in":   3600,
				}), nil

			case r.Method == http.MethodGet && r.URL.Path == "/v1/config":
				if r.Header.Get("Authorization") != "Bearer tok-1" {
					return jsonHTTPResponse(http.StatusUnauthorized, map[string]string{"error": "bad token"}), nil
				}
				configCalls.Add(1)
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"defaults":  map[string]string{"client.region": "eu-north-1"},
					"overrides": map[string]string{"prefix": "wh-1"},
				}), nil

			case r.Method == http.MethodGet && r.URL.Path == "/v1/wh-1/namespaces/otel\x1fprod/tables/logs":
				n := tableCalls.Add(1)
				// Force 1 token refresh on first call to exercise 401 retry path!
				if n == 1 && r.Header.Get("Authorization") == "Bearer tok-1" {
					return jsonHTTPResponse(http.StatusUnauthorized, map[string]string{"error": "expired"}), nil
				}
				if r.Header.Get("Authorization") != "Bearer tok-2" {
					return jsonHTTPResponse(http.StatusUnauthorized, map[string]string{"error": "expected refreshed token"}), nil
				}
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"metadata-location": "s3://vended-bkt/wh/otel/logs/metadata/v3.metadata.json",
					"metadata": map[string]any{
						"format-version":      3,
						"table-uuid":          "rest-uuid",
						"location":            "s3://vended-bkt/wh/otel/logs",
						"current-schema-id":   0,
						"current-snapshot-id": 4829104,
						"schemas": []map[string]any{{
							"schema-id": 0,
							"type":      "struct",
							"fields": []map[string]any{
								{"id": 1, "name": "service", "required": true, "type": "string"},
							},
						}},
						"snapshots": []map[string]any{{
							"snapshot-id":     4829104,
							"sequence-number": 5,
							"schema-id":       0,
							"manifest-list":   "s3://vended-bkt/wh/otel/logs/metadata/snap-4829104.avro",
						}},
					},
					"config": map[string]string{
						"s3.endpoint": "https://s3.eu-north-1.amazonaws.com",
					},
					"storage-credentials": []map[string]any{{
						"prefix": "s3://vended-bkt/wh/otel/logs",
						"config": map[string]string{
							"s3.access-key-id":     "ASIAVENDED",
							"s3.secret-access-key": "SECRETVENDED",
							"s3.session-token":     "TOKENVENDED",
						},
					}},
				}), nil
			default:
				return jsonHTTPResponse(http.StatusNotFound, map[string]string{"path": r.URL.Path}), nil
			}
		}),
	}

	rc, err := NewRESTCatalog(RESTCatalogConfig{
		BaseURL:            "https://catalog.internal:8181",
		Warehouse:          "s3://vended-bkt/wh",
		OAuth2ClientID:     "lynx",
		OAuth2ClientSecret: "secret",
		HTTPClient:         client,
	})
	if err != nil {
		t.Fatalf("NewRESTCatalog: %v", err)
	}

	snap, err := rc.LoadTable(context.Background(), TableIdent{
		Namespace: []string{"otel", "prod"},
		Name:      "logs",
	}, LoadOptions{SnapshotID: 4829104})
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	if snap.SnapshotID != 4829104 || snap.FormatVersion != 3 || snap.Location != "s3://vended-bkt/wh/otel/logs" {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if snap.VendedCredentials == nil || snap.VendedCredentials.AccessKeyID != "ASIAVENDED" ||
		snap.VendedCredentials.SessionToken != "TOKENVENDED" || snap.VendedCredentials.Region != "eu-north-1" {
		t.Fatalf("unexpected vended credentials: %+v", snap.VendedCredentials)
	}
	if tokenCalls.Load() != 2 || configCalls.Load() != 1 || tableCalls.Load() != 2 {
		t.Fatalf("unexpected call counts: token=%d config=%d table=%d", tokenCalls.Load(), configCalls.Load(), tableCalls.Load())
	}
}

func TestEqualityDeletePartitionScopingAndSpecEvolution(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	type row struct {
		ID int64  `parquet:"id"`
		P  string `parquet:"p"`
	}
	dataSchema := parquet.NewSchema("root", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
		"p":  parquet.FieldID(parquet.String(), 2),
	})
	type eqRow struct {
		ID int64 `parquet:"id"`
	}
	eqSchema := parquet.NewSchema("eq", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
	})

	manifestListSchema := `{
		"type":"record","name":"manifest_file","fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"manifest_length","type":"long"},
			{"name":"partition_spec_id","type":"int"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"}
		]
	}`
	spec0ManifestSchema := `{
		"type":"record","name":"manifest_entry","fields":[
			{"name":"status","type":"int"},
			{"name":"sequence_number","type":["null","long"]},
			{"name":"data_file","type":{"type":"record","name":"r2","fields":[
				{"name":"content","type":"int"},
				{"name":"file_path","type":"string"},
				{"name":"file_format","type":"string"},
				{"name":"partition","type":{"type":"record","name":"r102","fields":[
					{"name":"p","type":["null","string"]}
				]}},
				{"name":"record_count","type":"long"},
				{"name":"file_size_in_bytes","type":"long"},
				{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
			]}}
		]
	}`
	spec1VoidManifestSchema := `{
		"type":"record","name":"manifest_entry","fields":[
			{"name":"status","type":"int"},
			{"name":"sequence_number","type":["null","long"]},
			{"name":"data_file","type":{"type":"record","name":"r2","fields":[
				{"name":"content","type":"int"},
				{"name":"file_path","type":"string"},
				{"name":"file_format","type":"string"},
				{"name":"partition","type":{"type":"record","name":"r102","fields":[
					{"name":"p_void","type":["null","string"]}
				]}},
				{"name":"record_count","type":"long"},
				{"name":"file_size_in_bytes","type":"long"},
				{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
			]}}
		]
	}`
	spec2ManifestSchema := `{
		"type":"record","name":"manifest_entry","fields":[
			{"name":"status","type":"int"},
			{"name":"sequence_number","type":["null","long"]},
			{"name":"data_file","type":{"type":"record","name":"r2","fields":[
				{"name":"content","type":"int"},
				{"name":"file_path","type":"string"},
				{"name":"file_format","type":"string"},
				{"name":"partition","type":{"type":"record","name":"r102","fields":[
					{"name":"p","type":["null","string"]},
					{"name":"q","type":["null","string"]}
				]}},
				{"name":"record_count","type":"long"},
				{"name":"file_size_in_bytes","type":"long"},
				{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
			]}}
		]
	}`

	t.Run("partitioned_null_seq_and_global_void_spec", func(t *testing.T) {
		t.Parallel()
		store := objstore.NewMemStore()
		bucket := "eq-lake"

		aBytes := writeTestParquetBytes(t, []row{{ID: 7, P: "a"}, {ID: 8, P: "a"}}, dataSchema)
		bBytes := writeTestParquetBytes(t, []row{{ID: 7, P: "b"}, {ID: 8, P: "b"}}, dataSchema)
		a2Bytes := writeTestParquetBytes(t, []row{{ID: 7, P: "a"}, {ID: 9, P: "a"}}, dataSchema)
		nullBytes := writeTestParquetBytes(t, []row{{ID: 7, P: ""}}, dataSchema)
		eqABytes := writeTestParquetBytes(t, []eqRow{{ID: 7}}, eqSchema)
		eqNullBytes := writeTestParquetBytes(t, []eqRow{{ID: 7}}, eqSchema)
		eqGlobalBytes := writeTestParquetBytes(t, []eqRow{{ID: 8}}, eqSchema)

		putMemBytes(t, store, "tbl/data/a.parquet", aBytes)
		putMemBytes(t, store, "tbl/data/b.parquet", bBytes)
		putMemBytes(t, store, "tbl/data/a2.parquet", a2Bytes)
		putMemBytes(t, store, "tbl/data/null.parquet", nullBytes)
		putMemBytes(t, store, "tbl/data/eq-a.parquet", eqABytes)
		putMemBytes(t, store, "tbl/data/eq-null.parquet", eqNullBytes)
		putMemBytes(t, store, "tbl/data/eq-global.parquet", eqGlobalBytes)

		mData, err := encodeAvroOCF(spec0ManifestSchema, "null", []map[string]any{
			{
				"status": int32(1), "sequence_number": int64(1),
				"data_file": map[string]any{
					"content": int32(0), "file_path": "s3://eq-lake/tbl/data/a.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p": "a"},
					"record_count": int64(2), "file_size_in_bytes": int64(len(aBytes)), "equality_ids": nil,
				},
			},
			{
				"status": int32(1), "sequence_number": int64(1),
				"data_file": map[string]any{
					"content": int32(0), "file_path": "s3://eq-lake/tbl/data/b.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p": "b"},
					"record_count": int64(2), "file_size_in_bytes": int64(len(bBytes)), "equality_ids": nil,
				},
			},
			{
				// Same partition p=a, but seq=2 == eq-a seq=2: must NOT receive eq-a.
				"status": int32(1), "sequence_number": int64(2),
				"data_file": map[string]any{
					"content": int32(0), "file_path": "s3://eq-lake/tbl/data/a2.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p": "a"},
					"record_count": int64(2), "file_size_in_bytes": int64(len(a2Bytes)), "equality_ids": nil,
				},
			},
			{
				"status": int32(1), "sequence_number": int64(1),
				"data_file": map[string]any{
					"content": int32(0), "file_path": "s3://eq-lake/tbl/data/null.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p": nil},
					"record_count": int64(1), "file_size_in_bytes": int64(len(nullBytes)), "equality_ids": nil,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/metadata/m-data.avro", mData)

		mDelPart, err := encodeAvroOCF(spec0ManifestSchema, "null", []map[string]any{
			{
				"status": int32(1), "sequence_number": int64(2),
				"data_file": map[string]any{
					"content": int32(2), "file_path": "s3://eq-lake/tbl/data/eq-a.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p": "a"},
					"record_count": int64(1), "file_size_in_bytes": int64(len(eqABytes)), "equality_ids": []int32{1},
				},
			},
			{
				"status": int32(1), "sequence_number": int64(2),
				"data_file": map[string]any{
					"content": int32(2), "file_path": "s3://eq-lake/tbl/data/eq-null.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p": nil},
					"record_count": int64(1), "file_size_in_bytes": int64(len(eqNullBytes)), "equality_ids": []int32{1},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/metadata/m-del-part.avro", mDelPart)

		mDelGlobal, err := encodeAvroOCF(spec1VoidManifestSchema, "null", []map[string]any{
			{
				"status": int32(1), "sequence_number": int64(3),
				"data_file": map[string]any{
					"content": int32(2), "file_path": "s3://eq-lake/tbl/data/eq-global.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p_void": nil},
					"record_count": int64(1), "file_size_in_bytes": int64(len(eqGlobalBytes)), "equality_ids": []int32{1},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/metadata/m-del-global.avro", mDelGlobal)

		ml100, err := encodeAvroOCF(manifestListSchema, "null", []map[string]any{
			{"manifest_path": "s3://eq-lake/tbl/metadata/m-data.avro", "manifest_length": int64(len(mData)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
		})
		if err != nil {
			t.Fatal(err)
		}
		ml200, err := encodeAvroOCF(manifestListSchema, "null", []map[string]any{
			{"manifest_path": "s3://eq-lake/tbl/metadata/m-data.avro", "manifest_length": int64(len(mData)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
			{"manifest_path": "s3://eq-lake/tbl/metadata/m-del-part.avro", "manifest_length": int64(len(mDelPart)), "partition_spec_id": int32(0), "content": int32(1), "sequence_number": int64(2)},
		})
		if err != nil {
			t.Fatal(err)
		}
		ml300, err := encodeAvroOCF(manifestListSchema, "null", []map[string]any{
			{"manifest_path": "s3://eq-lake/tbl/metadata/m-data.avro", "manifest_length": int64(len(mData)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
			{"manifest_path": "s3://eq-lake/tbl/metadata/m-del-part.avro", "manifest_length": int64(len(mDelPart)), "partition_spec_id": int32(0), "content": int32(1), "sequence_number": int64(2)},
			{"manifest_path": "s3://eq-lake/tbl/metadata/m-del-global.avro", "manifest_length": int64(len(mDelGlobal)), "partition_spec_id": int32(1), "content": int32(1), "sequence_number": int64(3)},
		})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/metadata/snap-100.avro", ml100)
		putMemBytes(t, store, "tbl/metadata/snap-200.avro", ml200)
		putMemBytes(t, store, "tbl/metadata/snap-300.avro", ml300)

		metaRaw, _ := json.Marshal(map[string]any{
			"format-version":      2,
			"table-uuid":          "eq-part-uuid",
			"location":            "s3://eq-lake/tbl",
			"current-schema-id":   0,
			"current-snapshot-id": 200,
			"default-spec-id":     0,
			"schemas": []map[string]any{{
				"schema-id": 0, "type": "struct",
				"fields": []map[string]any{
					{"id": 1, "name": "id", "required": true, "type": "long"},
					{"id": 2, "name": "p", "required": false, "type": "string"},
				},
			}},
			"partition-specs": []map[string]any{
				{"spec-id": 0, "fields": []map[string]any{
					{"source-id": 2, "field-id": 1000, "name": "p", "transform": "identity"},
				}},
				{"spec-id": 1, "fields": []map[string]any{
					{"source-id": 2, "field-id": 1000, "name": "p_void", "transform": "void"},
				}},
			},
			"snapshots": []map[string]any{
				{"snapshot-id": 100, "sequence-number": 1, "schema-id": 0, "manifest-list": "s3://eq-lake/tbl/metadata/snap-100.avro"},
				{"snapshot-id": 200, "sequence-number": 2, "schema-id": 0, "manifest-list": "s3://eq-lake/tbl/metadata/snap-200.avro"},
				{"snapshot-id": 300, "sequence-number": 3, "schema-id": 0, "manifest-list": "s3://eq-lake/tbl/metadata/snap-300.avro"},
			},
		})
		putMemBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
		putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

		direct := &DirectS3Catalog{Store: store, Bucket: bucket}
		autoCat := &AutoCatalog{Store: store, Bucket: bucket}

		// Snapshot 200: partitioned eq deletes apply ONLY to matching partition and strictly older seq.
		snap200, err := direct.LoadTable(ctx, TableIdent{Location: "s3://eq-lake/tbl"}, LoadOptions{SnapshotID: 200})
		if err != nil {
			t.Fatal(err)
		}
		tasks200, _, err := PlanScan(ctx, snap200, store, bucket, "", nil, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		want200 := map[string][]string{
			"s3://eq-lake/tbl/data/a.parquet":    {"s3://eq-lake/tbl/data/eq-a.parquet"},
			"s3://eq-lake/tbl/data/a2.parquet":   nil,
			"s3://eq-lake/tbl/data/b.parquet":    nil,
			"s3://eq-lake/tbl/data/null.parquet": {"s3://eq-lake/tbl/data/eq-null.parquet"},
		}
		for _, task := range tasks200 {
			got := make([]string, len(task.EqDeleteFiles))
			for i, d := range task.EqDeleteFiles {
				got[i] = d.FilePath
			}
			want := want200[task.DataFilePath]
			if len(got) != len(want) || (len(want) == 1 && got[0] != want[0]) {
				t.Fatalf("snap200 PlanScan %s: got eq deletes %v, want %v", task.DataFilePath, got, want)
			}
		}

		// Verify AutoCatalog/IcebergCatalog parity on Snapshot 200.
		files200, err := autoCat.ListFiles(ctx, "s3://eq-lake/tbl", 200)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files200 {
			wantHas := len(want200[f.URI]) > 0
			if f.HasEqualityDeletes != wantHas {
				t.Fatalf("snap200 AutoCatalog %s: HasEqualityDeletes=%v, want %v", f.URI, f.HasEqualityDeletes, wantHas)
			}
		}

		// Snapshot 300: unpartitioned (void-only spec 1) equality delete at seq 3 applies globally to ALL 4 files!
		snap300, err := direct.LoadTable(ctx, TableIdent{Location: "s3://eq-lake/tbl"}, LoadOptions{SnapshotID: 300})
		if err != nil {
			t.Fatal(err)
		}
		tasks300, _, err := PlanScan(ctx, snap300, store, bucket, "", nil, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, task := range tasks300 {
			wantCount := len(want200[task.DataFilePath]) + 1
			if len(task.EqDeleteFiles) != wantCount {
				t.Fatalf("snap300 PlanScan %s: got %d eq deletes (%+v), want %d", task.DataFilePath, len(task.EqDeleteFiles), task.EqDeleteFiles, wantCount)
			}
		}
		files300, err := autoCat.ListFiles(ctx, "s3://eq-lake/tbl", 300)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files300 {
			wantCount := len(want200[f.URI]) + 1
			if len(f.EqualityDeleteSets) != wantCount {
				t.Fatalf("snap300 AutoCatalog %s: got %d eq delete sets, want %d", f.URI, len(f.EqualityDeleteSets), wantCount)
			}
		}

		// Snapshot 100: zero equality deletes on all files.
		files100, err := autoCat.ListFiles(ctx, "s3://eq-lake/tbl", 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files100 {
			if f.HasEqualityDeletes {
				t.Fatalf("snap100 %s must have no equality deletes", f.URI)
			}
		}
	})

	t.Run("spec_evolution_different_spec_ids_isolated", func(t *testing.T) {
		t.Parallel()
		store := objstore.NewMemStore()
		bucket := "evo-eq"

		dBytes := writeTestParquetBytes(t, []row{{ID: 7, P: "a"}}, dataSchema)
		eqBytes := writeTestParquetBytes(t, []eqRow{{ID: 7}}, eqSchema)
		putMemBytes(t, store, "tbl/data/unpart.parquet", dBytes)
		putMemBytes(t, store, "tbl/data/spec0-a.parquet", dBytes)
		putMemBytes(t, store, "tbl/data/spec2-ax.parquet", dBytes)
		putMemBytes(t, store, "tbl/data/spec2-ay.parquet", dBytes)
		putMemBytes(t, store, "tbl/data/eq-spec2-ax.parquet", eqBytes)

		unpartSchema := `{
			"type":"record","name":"manifest_entry","fields":[
				{"name":"status","type":"int"},
				{"name":"sequence_number","type":["null","long"]},
				{"name":"data_file","type":{"type":"record","name":"r2","fields":[
					{"name":"content","type":"int"},
					{"name":"file_path","type":"string"},
					{"name":"file_format","type":"string"},
					{"name":"record_count","type":"long"},
					{"name":"file_size_in_bytes","type":"long"},
					{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
				]}}
			]
		}`
		mUnpart, err := encodeAvroOCF(unpartSchema, "null", []map[string]any{{
			"status": int32(1), "sequence_number": int64(1),
			"data_file": map[string]any{
				"content": int32(0), "file_path": "s3://evo-eq/tbl/data/unpart.parquet",
				"file_format": "PARQUET", "record_count": int64(1), "file_size_in_bytes": int64(len(dBytes)), "equality_ids": nil,
			},
		}})
		if err != nil {
			t.Fatal(err)
		}
		mSpec0, err := encodeAvroOCF(spec0ManifestSchema, "null", []map[string]any{{
			"status": int32(1), "sequence_number": int64(1),
			"data_file": map[string]any{
				"content": int32(0), "file_path": "s3://evo-eq/tbl/data/spec0-a.parquet",
				"file_format": "PARQUET", "partition": map[string]any{"p": "a"},
				"record_count": int64(1), "file_size_in_bytes": int64(len(dBytes)), "equality_ids": nil,
			},
		}})
		if err != nil {
			t.Fatal(err)
		}
		mSpec2Data, err := encodeAvroOCF(spec2ManifestSchema, "null", []map[string]any{
			{
				"status": int32(1), "sequence_number": int64(2),
				"data_file": map[string]any{
					"content": int32(0), "file_path": "s3://evo-eq/tbl/data/spec2-ax.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p": "a", "q": "x"},
					"record_count": int64(1), "file_size_in_bytes": int64(len(dBytes)), "equality_ids": nil,
				},
			},
			{
				"status": int32(1), "sequence_number": int64(2),
				"data_file": map[string]any{
					"content": int32(0), "file_path": "s3://evo-eq/tbl/data/spec2-ay.parquet",
					"file_format": "PARQUET", "partition": map[string]any{"p": "a", "q": "y"},
					"record_count": int64(1), "file_size_in_bytes": int64(len(dBytes)), "equality_ids": nil,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		mSpec2Del, err := encodeAvroOCF(spec2ManifestSchema, "null", []map[string]any{{
			"status": int32(1), "sequence_number": int64(3),
			"data_file": map[string]any{
				"content": int32(2), "file_path": "s3://evo-eq/tbl/data/eq-spec2-ax.parquet",
				"file_format": "PARQUET", "partition": map[string]any{"p": "a", "q": "x"},
				"record_count": int64(1), "file_size_in_bytes": int64(len(eqBytes)), "equality_ids": []int32{1},
			},
		}})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/metadata/m-unpart.avro", mUnpart)
		putMemBytes(t, store, "tbl/metadata/m-spec0.avro", mSpec0)
		putMemBytes(t, store, "tbl/metadata/m-spec2-data.avro", mSpec2Data)
		putMemBytes(t, store, "tbl/metadata/m-spec2-del.avro", mSpec2Del)

		ml, err := encodeAvroOCF(manifestListSchema, "null", []map[string]any{
			{"manifest_path": "s3://evo-eq/tbl/metadata/m-unpart.avro", "manifest_length": int64(len(mUnpart)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
			{"manifest_path": "s3://evo-eq/tbl/metadata/m-spec0.avro", "manifest_length": int64(len(mSpec0)), "partition_spec_id": int32(1), "content": int32(0), "sequence_number": int64(1)},
			{"manifest_path": "s3://evo-eq/tbl/metadata/m-spec2-data.avro", "manifest_length": int64(len(mSpec2Data)), "partition_spec_id": int32(2), "content": int32(0), "sequence_number": int64(2)},
			{"manifest_path": "s3://evo-eq/tbl/metadata/m-spec2-del.avro", "manifest_length": int64(len(mSpec2Del)), "partition_spec_id": int32(2), "content": int32(1), "sequence_number": int64(3)},
		})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/metadata/snap-1.avro", ml)

		metaRaw, _ := json.Marshal(map[string]any{
			"format-version":      2,
			"table-uuid":          "evo-spec-uuid",
			"location":            "s3://evo-eq/tbl",
			"current-schema-id":   0,
			"current-snapshot-id": 1,
			"default-spec-id":     2,
			"schemas": []map[string]any{{
				"schema-id": 0, "type": "struct",
				"fields": []map[string]any{
					{"id": 1, "name": "id", "required": true, "type": "long"},
					{"id": 2, "name": "p", "required": false, "type": "string"},
					{"id": 3, "name": "q", "required": false, "type": "string"},
				},
			}},
			"partition-specs": []map[string]any{
				{"spec-id": 0, "fields": []map[string]any{}},
				{"spec-id": 1, "fields": []map[string]any{
					{"source-id": 2, "field-id": 1000, "name": "p", "transform": "identity"},
				}},
				{"spec-id": 2, "fields": []map[string]any{
					{"source-id": 2, "field-id": 1000, "name": "p", "transform": "identity"},
					{"source-id": 3, "field-id": 1001, "name": "q", "transform": "identity"},
				}},
			},
			"snapshots": []map[string]any{
				{"snapshot-id": 1, "sequence-number": 3, "schema-id": 0, "manifest-list": "s3://evo-eq/tbl/metadata/snap-1.avro"},
			},
		})
		putMemBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
		putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

		// Partitioned eq delete under spec 2 (p=a, q=x) must ONLY match spec2-ax.parquet,
		// NOT spec2-ay.parquet, NOT spec0-a.parquet (spec 1), and NOT unpart.parquet (spec 0).
		files, err := (&AutoCatalog{Store: store, Bucket: bucket}).ListFiles(ctx, "s3://evo-eq/tbl", 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 4 {
			t.Fatalf("got %d files, want 4", len(files))
		}
		for _, f := range files {
			want := f.URI == "s3://evo-eq/tbl/data/spec2-ax.parquet"
			if f.HasEqualityDeletes != want {
				t.Fatalf("%s: HasEqualityDeletes=%v, want %v", f.URI, f.HasEqualityDeletes, want)
			}
		}
	})
}

func TestDeletionVectorMetadataMismatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := objstore.NewMemStore()
	defer store.Close()

	a := goaring64.Of(0, 1, 599, 600, 1199)
	b := goaring64.Of(0, 2, 600, 701, 1199)
	raw, off, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://lake/a.parquet", SnapshotID: -1, SequenceNumber: -1, Bitmap: a},
		{ReferencedDataFile: "s3://lake/b.parquet", SnapshotID: -1, SequenceNumber: -1, Bitmap: b},
	})
	if err != nil {
		t.Fatal(err)
	}
	putMemBytes(t, store, "packed.puffin", raw)

	// Warm a MetadataCache with valid blob B first to ensure cache hits never
	// bypass footer/cardinality/bounds validation for mismatched requests.
	mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil)
	validB, err := LoadDeletionVector(ctx, store, "lake", "", mc, &DeletionVectorRef{
		FilePath:               "s3://lake/packed.puffin",
		FileSizeBytes:          int64(len(raw)),
		ContentOffset:          off[1][0],
		ContentSizeInBytes:     off[1][1],
		Cardinality:            5,
		ReferencedDataFile:     "s3://lake/b.parquet",
		DataFileRecordCount:    1200,
		HasDataFileRecordCount: true,
	}, nil)
	if err != nil || !validB.Equal(b) {
		t.Fatalf("valid load failed: err=%v bm=%v", err, validB)
	}

	for _, cacheMode := range []struct {
		name string
		mc   *MetadataCache
	}{
		{"uncached", nil},
		{"warm-cache", mc},
	} {
		for _, tc := range []struct {
			name        string
			offset      int64
			size        int64
			cardinality int64
			ref         string
			dataRecs    int64
			hasDataRecs bool
		}{
			{"cardinality", off[0][0], off[0][1], 6, "s3://lake/a.parquet", 1200, true},
			{"length", off[0][0], off[0][1] + 1, 5, "s3://lake/a.parquet", 1200, true},
			{"wrong-target", off[1][0], off[1][1], 5, "s3://lake/a.parquet", 1200, true},
			{"row-out-of-bounds", off[0][0], off[0][1], 5, "s3://lake/a.parquet", 1199, true},
			{"zero-row-datafile", off[0][0], off[0][1], 5, "s3://lake/a.parquet", 0, true},
			{"missing-fallback-blob", 0, 0, 5, "s3://lake/missing.parquet", 1200, true},
			{"offset-without-size", off[0][0], 0, 5, "s3://lake/a.parquet", 1200, true},
			{"missing-ref", off[0][0], off[0][1], 5, "", 1200, true},
		} {
			t.Run(cacheMode.name+"/"+tc.name, func(t *testing.T) {
				got, err := LoadDeletionVector(ctx, store, "lake", "", cacheMode.mc, &DeletionVectorRef{
					FilePath:               "s3://lake/packed.puffin",
					ContentOffset:          tc.offset,
					ContentSizeInBytes:     tc.size,
					Cardinality:            tc.cardinality,
					ReferencedDataFile:     tc.ref,
					DataFileRecordCount:    tc.dataRecs,
					HasDataFileRecordCount: tc.hasDataRecs,
				}, nil)
				if !errors.Is(err, ErrInvalidDeletionVector) {
					t.Fatalf("expected ErrInvalidDeletionVector, got err=%v bm=%v", err, got)
				}
			})
		}
	}

	// ParseDeletionVectorV1 must reject trailing bytes outside the DV frame
	// and trailing bytes inside the Roaring64 payload even with valid CRC32.
	encA, err := EncodeDeletionVectorV1(a)
	if err != nil {
		t.Fatal(err)
	}
	withTrailingOutside := append(bytes.Clone(encA), 0x00)
	if _, err := ParseDeletionVectorV1(withTrailingOutside); !errors.Is(err, ErrInvalidDeletionVector) {
		t.Fatalf("expected ErrInvalidDeletionVector on trailing outer byte, got %v", err)
	}

	var rb bytes.Buffer
	if _, err := a.WriteTo(&rb); err != nil {
		t.Fatal(err)
	}
	rb.WriteByte(0x00) // trailing garbage inside roaring64 section
	innerPayload := append(bytes.Clone(dvMagicBytes[:]), rb.Bytes()...)
	var withTrailingInside []byte
	withTrailingInside = binary.BigEndian.AppendUint32(withTrailingInside, uint32(len(innerPayload)))
	withTrailingInside = append(withTrailingInside, innerPayload...)
	withTrailingInside = binary.BigEndian.AppendUint32(withTrailingInside, ieeeCRC32(innerPayload))
	if _, err := ParseDeletionVectorV1(withTrailingInside); !errors.Is(err, ErrInvalidDeletionVector) {
		t.Fatalf("expected ErrInvalidDeletionVector on trailing inner roaring64 byte, got %v", err)
	}
}

func ieeeCRC32(b []byte) uint32 {
	var crc uint32 = 0xFFFFFFFF
	for _, c := range b {
		crc ^= uint32(c)
		for range 8 {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ 0xEDB88320
			} else {
				crc >>= 1
			}
		}
	}

	return ^crc
}

func TestIcebergV3DVValidationSemanticsAndFormatVersions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 1. Reject unsupported higher/invalid format versions BEFORE planning.
	for _, badVer := range []int{0, -1, 4, 99} {
		metaRaw, _ := json.Marshal(map[string]any{
			"format-version":      badVer,
			"table-uuid":          "bad-ver",
			"location":            "s3://lake/tbl",
			"current-schema-id":   0,
			"current-snapshot-id": 1,
			"schemas": []map[string]any{{
				"schema-id": 0, "type": "struct",
				"fields": []map[string]any{{"id": 1, "name": "id", "required": true, "type": "long"}},
			}},
			"snapshots": []map[string]any{{
				"snapshot-id": 1, "sequence-number": 1, "schema-id": 0,
				"manifest-list": "s3://lake/tbl/metadata/missing.avro",
			}},
		})
		if _, err := ParseTableMetadata(metaRaw, "s3://lake/tbl/metadata/v1.metadata.json", 0); !errors.Is(err, ErrUnsupportedFormatVersion) {
			t.Fatalf("format-version=%d: expected ErrUnsupportedFormatVersion, got %v", badVer, err)
		}
		store := objstore.NewMemStore()
		putMemBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
		putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))
		if _, err := (&DirectS3Catalog{Store: store, Bucket: "lake"}).LoadTable(ctx, TableIdent{Location: "s3://lake/tbl"}, LoadOptions{}); !errors.Is(err, ErrUnsupportedFormatVersion) {
			t.Fatalf("DirectS3Catalog format-version=%d: expected ErrUnsupportedFormatVersion, got %v", badVer, err)
		}
		if _, err := (&AutoCatalog{Store: store, Bucket: "lake"}).ListFiles(ctx, "s3://lake/tbl", 0); !errors.Is(err, ErrUnsupportedFormatVersion) {
			t.Fatalf("AutoCatalog format-version=%d: expected ErrUnsupportedFormatVersion, got %v", badVer, err)
		}
	}

	// 2. Iceberg v3 scan semantics:
	//    - File A has an applicable DV -> legacy v2 pos-delete Parquet for A is NOT read.
	//    - File B has NO DV -> legacy v2 pos-delete Parquet for B IS read and applied.
	//    - Equality deletes apply independently to both A and B.
	t.Run("v3_dv_supersedes_v2_pos_deletes_per_file", func(t *testing.T) {
		t.Parallel()
		store := objstore.NewMemStore()
		bucket := "v3-lake"

		type row struct {
			ID int64 `parquet:"id"`
		}
		pqSchema := parquet.NewSchema("root", parquet.Group{
			"id": parquet.FieldID(parquet.Int(64), 1),
		})
		aBytes := writeTestParquetBytes(t, []row{{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}}, pqSchema)
		bBytes := writeTestParquetBytes(t, []row{{ID: 10}, {ID: 11}, {ID: 12}, {ID: 13}}, pqSchema)
		putMemBytes(t, store, "tbl/data/a.parquet", aBytes)
		putMemBytes(t, store, "tbl/data/b.parquet", bBytes)

		dvA := goaring64.Of(0, 2)
		puffinBytes, offs, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
			{ReferencedDataFile: "s3://v3-lake/tbl/data/a.parquet", SnapshotID: 10, SequenceNumber: 3, Bitmap: dvA},
		})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/data/dv.puffin", puffinBytes)

		type posDel struct {
			FilePath string `parquet:"file_path"`
			Pos      int64  `parquet:"pos"`
		}
		posSchema := parquet.NewSchema("pos", parquet.Group{
			"file_path": parquet.FieldID(parquet.String(), 2147483546),
			"pos":       parquet.FieldID(parquet.Int(64), 2147483545),
		})
		posBBytes := writeTestParquetBytes(t, []posDel{
			{FilePath: "s3://v3-lake/tbl/data/b.parquet", Pos: 1},
		}, posSchema)
		putMemBytes(t, store, "tbl/data/pos-b.parquet", posBBytes)
		// Deliberately do NOT put pos-a-stale.parquet into MemStore: if the reader
		// tries to read legacy v2 positional deletes for file A (which has a DV), it fails!

		eqBytes := writeTestParquetBytes(t, []row{{ID: 3}, {ID: 13}}, pqSchema)
		putMemBytes(t, store, "tbl/data/eq.parquet", eqBytes)

		mSchema := `{
			"type":"record","name":"manifest_entry","fields":[
				{"name":"status","type":"int"},
				{"name":"sequence_number","type":["null","long"]},
				{"name":"data_file","type":{"type":"record","name":"r2","fields":[
					{"name":"content","type":"int"},
					{"name":"file_path","type":"string"},
					{"name":"file_format","type":"string"},
					{"name":"record_count","type":"long"},
					{"name":"file_size_in_bytes","type":"long"},
					{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]},
					{"name":"referenced_data_file","type":["null","string"]},
					{"name":"content_offset","type":["null","long"]},
					{"name":"content_size_in_bytes","type":["null","long"]}
				]}}
			]
		}`
		mData, err := encodeAvroOCF(mSchema, "null", []map[string]any{
			{
				"status": int32(1), "sequence_number": int64(1),
				"data_file": map[string]any{
					"content": int32(0), "file_path": "s3://v3-lake/tbl/data/a.parquet",
					"file_format": "PARQUET", "record_count": int64(4), "file_size_in_bytes": int64(len(aBytes)),
					"equality_ids": nil, "referenced_data_file": nil, "content_offset": nil, "content_size_in_bytes": nil,
				},
			},
			{
				"status": int32(1), "sequence_number": int64(1),
				"data_file": map[string]any{
					"content": int32(0), "file_path": "s3://v3-lake/tbl/data/b.parquet",
					"file_format": "PARQUET", "record_count": int64(4), "file_size_in_bytes": int64(len(bBytes)),
					"equality_ids": nil, "referenced_data_file": nil, "content_offset": nil, "content_size_in_bytes": nil,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		mDel, err := encodeAvroOCF(mSchema, "null", []map[string]any{
			{
				"status": int32(1), "sequence_number": int64(2),
				"data_file": map[string]any{
					"content": int32(1), "file_path": "s3://v3-lake/tbl/data/pos-a-stale.parquet",
					"file_format": "PARQUET", "record_count": int64(1), "file_size_in_bytes": int64(100),
					"equality_ids": nil, "referenced_data_file": "s3://v3-lake/tbl/data/a.parquet",
					"content_offset": nil, "content_size_in_bytes": nil,
				},
			},
			{
				"status": int32(1), "sequence_number": int64(2),
				"data_file": map[string]any{
					"content": int32(1), "file_path": "s3://v3-lake/tbl/data/pos-b.parquet",
					"file_format": "PARQUET", "record_count": int64(1), "file_size_in_bytes": int64(len(posBBytes)),
					"equality_ids": nil, "referenced_data_file": "s3://v3-lake/tbl/data/b.parquet",
					"content_offset": nil, "content_size_in_bytes": nil,
				},
			},
			{
				"status": int32(1), "sequence_number": int64(3),
				"data_file": map[string]any{
					"content": int32(1), "file_path": "s3://v3-lake/tbl/data/dv.puffin",
					"file_format": "PUFFIN", "record_count": int64(2), "file_size_in_bytes": int64(len(puffinBytes)),
					"equality_ids": nil, "referenced_data_file": "s3://v3-lake/tbl/data/a.parquet",
					"content_offset": offs[0][0], "content_size_in_bytes": offs[0][1],
				},
			},
			{
				"status": int32(1), "sequence_number": int64(4),
				"data_file": map[string]any{
					"content": int32(2), "file_path": "s3://v3-lake/tbl/data/eq.parquet",
					"file_format": "PARQUET", "record_count": int64(2), "file_size_in_bytes": int64(len(eqBytes)),
					"equality_ids": []int32{1}, "referenced_data_file": nil,
					"content_offset": nil, "content_size_in_bytes": nil,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/metadata/m-data.avro", mData)
		putMemBytes(t, store, "tbl/metadata/m-del.avro", mDel)

		mlSchema := `{"type":"record","name":"manifest_file","fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"manifest_length","type":"long"},
			{"name":"partition_spec_id","type":"int"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"}
		]}`
		ml, err := encodeAvroOCF(mlSchema, "null", []map[string]any{
			{"manifest_path": "s3://v3-lake/tbl/metadata/m-data.avro", "manifest_length": int64(len(mData)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
			{"manifest_path": "s3://v3-lake/tbl/metadata/m-del.avro", "manifest_length": int64(len(mDel)), "partition_spec_id": int32(0), "content": int32(1), "sequence_number": int64(4)},
		})
		if err != nil {
			t.Fatal(err)
		}
		putMemBytes(t, store, "tbl/metadata/snap-10.avro", ml)

		metaRaw, _ := json.Marshal(map[string]any{
			"format-version": 3, "table-uuid": "v3-sem", "location": "s3://v3-lake/tbl",
			"current-schema-id": 0, "current-snapshot-id": 10, "default-spec-id": 0,
			"schemas":         []map[string]any{{"schema-id": 0, "type": "struct", "fields": []map[string]any{{"id": 1, "name": "id", "required": true, "type": "long"}}}},
			"partition-specs": []map[string]any{{"spec-id": 0, "fields": []map[string]any{}}},
			"snapshots":       []map[string]any{{"snapshot-id": 10, "sequence-number": 4, "schema-id": 0, "manifest-list": "s3://v3-lake/tbl/metadata/snap-10.avro"}},
		})
		putMemBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
		putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

		files, err := (&AutoCatalog{Store: store, Bucket: bucket}).ListFiles(ctx, "s3://v3-lake/tbl", 0)
		if err != nil {
			t.Fatalf("AutoCatalog.ListFiles failed (likely tried to read superseded v2 pos-a-stale.parquet): %v", err)
		}
		if len(files) != 2 {
			t.Fatalf("got %d files, want 2", len(files))
		}
		if !files[0].PositionalDeletes.Equal(dvA) || !files[0].HasEqualityDeletes {
			t.Fatalf("file A unexpected deletes: pos=%v eq=%v", files[0].PositionalDeletes, files[0].HasEqualityDeletes)
		}
		if files[1].PositionalDeletes == nil || files[1].PositionalDeletes.Count() != 1 || !files[1].PositionalDeletes.Contains(1) || !files[1].HasEqualityDeletes {
			t.Fatalf("file B unexpected deletes: pos=%v eq=%v", files[1].PositionalDeletes, files[1].HasEqualityDeletes)
		}
	})

	// 3. Reject duplicate applicable DVs and incomplete DV manifest entries.
	t.Run("reject_duplicate_and_incomplete_dv_entries", func(t *testing.T) {
		t.Parallel()
		bm := goaring64.Of(0)
		puffinBytes, offs, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
			{ReferencedDataFile: "s3://dup-lake/tbl/data/a.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm},
		})
		if err != nil {
			t.Fatal(err)
		}

		mSchema := `{
			"type":"record","name":"manifest_entry","fields":[
				{"name":"status","type":"int"},
				{"name":"sequence_number","type":["null","long"]},
				{"name":"data_file","type":{"type":"record","name":"r2","fields":[
					{"name":"content","type":"int"},
					{"name":"file_path","type":"string"},
					{"name":"file_format","type":"string"},
					{"name":"record_count","type":["null","long"]},
					{"name":"file_size_in_bytes","type":"long"},
					{"name":"referenced_data_file","type":["null","string"]},
					{"name":"content_offset","type":["null","long"]},
					{"name":"content_size_in_bytes","type":["null","long"]}
				]}}
			]
		}`
		mlSchema := `{"type":"record","name":"manifest_file","fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"manifest_length","type":"long"},
			{"name":"partition_spec_id","type":"int"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"}
		]}`

		cases := []struct {
			name       string
			delEntries []map[string]any
		}{
			{
				name: "duplicate_applicable_dv",
				delEntries: []map[string]any{
					{
						"status": int32(1), "sequence_number": int64(2),
						"data_file": map[string]any{
							"content": int32(1), "file_path": "s3://dup-lake/tbl/data/dv.puffin",
							"file_format": "PUFFIN", "record_count": int64(1), "file_size_in_bytes": int64(len(puffinBytes)),
							"referenced_data_file": "s3://dup-lake/tbl/data/a.parquet",
							"content_offset":       offs[0][0], "content_size_in_bytes": offs[0][1],
						},
					},
					{
						"status": int32(1), "sequence_number": int64(3),
						"data_file": map[string]any{
							"content": int32(1), "file_path": "s3://dup-lake/tbl/data/dv.puffin",
							"file_format": "PUFFIN", "record_count": int64(1), "file_size_in_bytes": int64(len(puffinBytes)),
							"referenced_data_file": "s3://dup-lake/tbl/data/a.parquet",
							"content_offset":       offs[0][0], "content_size_in_bytes": offs[0][1],
						},
					},
				},
			},
			{
				name: "missing_referenced_data_file",
				delEntries: []map[string]any{{
					"status": int32(1), "sequence_number": int64(2),
					"data_file": map[string]any{
						"content": int32(1), "file_path": "s3://dup-lake/tbl/data/dv.puffin",
						"file_format": "PUFFIN", "record_count": int64(1), "file_size_in_bytes": int64(len(puffinBytes)),
						"referenced_data_file": nil,
						"content_offset":       offs[0][0], "content_size_in_bytes": offs[0][1],
					},
				}},
			},
			{
				name: "missing_content_offset",
				delEntries: []map[string]any{{
					"status": int32(1), "sequence_number": int64(2),
					"data_file": map[string]any{
						"content": int32(1), "file_path": "s3://dup-lake/tbl/data/dv.puffin",
						"file_format": "PUFFIN", "record_count": int64(1), "file_size_in_bytes": int64(len(puffinBytes)),
						"referenced_data_file": "s3://dup-lake/tbl/data/a.parquet",
						"content_offset":       nil, "content_size_in_bytes": offs[0][1],
					},
				}},
			},
			{
				name: "missing_record_count",
				delEntries: []map[string]any{{
					"status": int32(1), "sequence_number": int64(2),
					"data_file": map[string]any{
						"content": int32(1), "file_path": "s3://dup-lake/tbl/data/dv.puffin",
						"file_format": "PUFFIN", "record_count": nil, "file_size_in_bytes": int64(len(puffinBytes)),
						"referenced_data_file": "s3://dup-lake/tbl/data/a.parquet",
						"content_offset":       offs[0][0], "content_size_in_bytes": offs[0][1],
					},
				}},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				store := objstore.NewMemStore()
				putMemBytes(t, store, "tbl/data/dv.puffin", puffinBytes)
				mData, err := encodeAvroOCF(mSchema, "null", []map[string]any{{
					"status": int32(1), "sequence_number": int64(1),
					"data_file": map[string]any{
						"content": int32(0), "file_path": "s3://dup-lake/tbl/data/a.parquet",
						"file_format": "PARQUET", "record_count": int64(5), "file_size_in_bytes": int64(128),
						"referenced_data_file": nil, "content_offset": nil, "content_size_in_bytes": nil,
					},
				}})
				if err != nil {
					t.Fatal(err)
				}
				mDel, err := encodeAvroOCF(mSchema, "null", tc.delEntries)
				if err != nil {
					t.Fatal(err)
				}
				putMemBytes(t, store, "tbl/metadata/m-data.avro", mData)
				putMemBytes(t, store, "tbl/metadata/m-del.avro", mDel)
				ml, err := encodeAvroOCF(mlSchema, "null", []map[string]any{
					{"manifest_path": "s3://dup-lake/tbl/metadata/m-data.avro", "manifest_length": int64(len(mData)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
					{"manifest_path": "s3://dup-lake/tbl/metadata/m-del.avro", "manifest_length": int64(len(mDel)), "partition_spec_id": int32(0), "content": int32(1), "sequence_number": int64(3)},
				})
				if err != nil {
					t.Fatal(err)
				}
				putMemBytes(t, store, "tbl/metadata/snap-1.avro", ml)
				metaRaw, _ := json.Marshal(map[string]any{
					"format-version": 3, "table-uuid": "dup-dv", "location": "s3://dup-lake/tbl",
					"current-schema-id": 0, "current-snapshot-id": 1, "default-spec-id": 0,
					"schemas":   []map[string]any{{"schema-id": 0, "type": "struct", "fields": []map[string]any{{"id": 1, "name": "id", "required": true, "type": "long"}}}},
					"snapshots": []map[string]any{{"snapshot-id": 1, "sequence-number": 3, "schema-id": 0, "manifest-list": "s3://dup-lake/tbl/metadata/snap-1.avro"}},
				})
				putMemBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
				putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

				snap, err := (&DirectS3Catalog{Store: store, Bucket: "dup-lake"}).LoadTable(ctx, TableIdent{Location: "s3://dup-lake/tbl"}, LoadOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := PlanScan(ctx, snap, store, "dup-lake", "", nil, LoadOptions{}); !errors.Is(err, ErrInvalidDeletionVector) {
					t.Fatalf("PlanScan: expected ErrInvalidDeletionVector, got %v", err)
				}
				if _, err := (&AutoCatalog{Store: store, Bucket: "dup-lake"}).ListFiles(ctx, "s3://dup-lake/tbl", 0); !errors.Is(err, ErrInvalidDeletionVector) {
					t.Fatalf("AutoCatalog: expected ErrInvalidDeletionVector, got %v", err)
				}
			})
		}
	})

	// 4. Reject DV whose partition_spec_id or partition tuple disagrees with referenced_data_file.
	t.Run("reject_dv_partition_spec_or_tuple_mismatch", func(t *testing.T) {
		t.Parallel()
		bm := goaring64.Of(0)
		puffinBytes, offs, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
			{ReferencedDataFile: "s3://spec-lake/tbl/data/a.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm},
		})
		if err != nil {
			t.Fatal(err)
		}

		mSchemaPart := `{
			"type":"record","name":"manifest_entry","fields":[
				{"name":"status","type":"int"},
				{"name":"sequence_number","type":["null","long"]},
				{"name":"data_file","type":{"type":"record","name":"r2","fields":[
					{"name":"content","type":"int"},
					{"name":"file_path","type":"string"},
					{"name":"file_format","type":"string"},
					{"name":"partition","type":{"type":"record","name":"r102","fields":[
						{"name":"p","field-id":1000,"type":["null","string"]}
					]}},
					{"name":"record_count","type":"long"},
					{"name":"file_size_in_bytes","type":"long"},
					{"name":"referenced_data_file","type":["null","string"]},
					{"name":"content_offset","type":["null","long"]},
					{"name":"content_size_in_bytes","type":["null","long"]}
				]}}
			]
		}`
		mlSchema := `{"type":"record","name":"manifest_file","fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"manifest_length","type":"long"},
			{"name":"partition_spec_id","type":"int"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"}
		]}`

		for _, tc := range []struct {
			name      string
			delSpecID int32
			delPartP  string
		}{
			{"different_spec_id", 1, "a"},
			{"different_partition_tuple", 0, "b"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				store := objstore.NewMemStore()
				putMemBytes(t, store, "tbl/data/dv.puffin", puffinBytes)
				mData, err := encodeAvroOCF(mSchemaPart, "null", []map[string]any{{
					"status": int32(1), "sequence_number": int64(1),
					"data_file": map[string]any{
						"content": int32(0), "file_path": "s3://spec-lake/tbl/data/a.parquet",
						"file_format": "PARQUET", "partition": map[string]any{"p": "a"},
						"record_count": int64(5), "file_size_in_bytes": int64(128),
						"referenced_data_file": nil, "content_offset": nil, "content_size_in_bytes": nil,
					},
				}})
				if err != nil {
					t.Fatal(err)
				}
				mDel, err := encodeAvroOCF(mSchemaPart, "null", []map[string]any{{
					"status": int32(1), "sequence_number": int64(2),
					"data_file": map[string]any{
						"content": int32(1), "file_path": "s3://spec-lake/tbl/data/dv.puffin",
						"file_format": "PUFFIN", "partition": map[string]any{"p": tc.delPartP},
						"record_count": int64(1), "file_size_in_bytes": int64(len(puffinBytes)),
						"referenced_data_file": "s3://spec-lake/tbl/data/a.parquet",
						"content_offset":       offs[0][0], "content_size_in_bytes": offs[0][1],
					},
				}})
				if err != nil {
					t.Fatal(err)
				}
				putMemBytes(t, store, "tbl/metadata/m-data.avro", mData)
				putMemBytes(t, store, "tbl/metadata/m-del.avro", mDel)
				ml, err := encodeAvroOCF(mlSchema, "null", []map[string]any{
					{"manifest_path": "s3://spec-lake/tbl/metadata/m-data.avro", "manifest_length": int64(len(mData)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
					{"manifest_path": "s3://spec-lake/tbl/metadata/m-del.avro", "manifest_length": int64(len(mDel)), "partition_spec_id": tc.delSpecID, "content": int32(1), "sequence_number": int64(2)},
				})
				if err != nil {
					t.Fatal(err)
				}
				putMemBytes(t, store, "tbl/metadata/snap-1.avro", ml)
				metaRaw, _ := json.Marshal(map[string]any{
					"format-version": 3, "table-uuid": "spec-dv", "location": "s3://spec-lake/tbl",
					"current-schema-id": 0, "current-snapshot-id": 1, "default-spec-id": 0,
					"schemas": []map[string]any{{"schema-id": 0, "type": "struct", "fields": []map[string]any{
						{"id": 1, "name": "id", "required": true, "type": "long"},
						{"id": 2, "name": "p", "required": false, "type": "string"},
					}}},
					"partition-specs": []map[string]any{
						{"spec-id": 0, "fields": []map[string]any{{"source-id": 2, "field-id": 1000, "name": "p", "transform": "identity"}}},
						{"spec-id": 1, "fields": []map[string]any{{"source-id": 2, "field-id": 1000, "name": "p", "transform": "identity"}}},
					},
					"snapshots": []map[string]any{{"snapshot-id": 1, "sequence-number": 2, "schema-id": 0, "manifest-list": "s3://spec-lake/tbl/metadata/snap-1.avro"}},
				})
				putMemBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
				putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

				snap, err := (&DirectS3Catalog{Store: store, Bucket: "spec-lake"}).LoadTable(ctx, TableIdent{Location: "s3://spec-lake/tbl"}, LoadOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := PlanScan(ctx, snap, store, "spec-lake", "", nil, LoadOptions{}); !errors.Is(err, ErrInvalidDeletionVector) {
					t.Fatalf("PlanScan: expected ErrInvalidDeletionVector, got %v", err)
				}
				if _, err := (&AutoCatalog{Store: store, Bucket: "spec-lake"}).ListFiles(ctx, "s3://spec-lake/tbl", 0); !errors.Is(err, ErrInvalidDeletionVector) {
					t.Fatalf("AutoCatalog: expected ErrInvalidDeletionVector, got %v", err)
				}
			})
		}
	})
}

func TestPuffinLargeMultiBlobFooterAmortizationAndCache(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rawStore := objstore.NewMemStore()
	store := &countingStore{Store: rawStore}

	// Create 3 large DVs so total Puffin file exceeds puffinSpeculativeTailBytes (64 KiB)
	// and blob 0 lies outside the 64 KiB tail window.
	makeBM := func(start uint64) *goaring64.Bitmap {
		var bd goaring64.Builder
		for i := range uint64(30000) {
			bd.Add(start + i*19)
		}

		return bd.Bitmap(nil)
	}
	bm0, bm1, bm2 := makeBM(0), makeBM(1), makeBM(2)
	puffinBytes, offs, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://lake/f0.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm0},
		{ReferencedDataFile: "s3://lake/f1.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm1},
		{ReferencedDataFile: "s3://lake/f2.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm2},
	})
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(puffinBytes)) <= puffinSpeculativeTailBytes {
		t.Fatalf("expected puffin file > %d bytes, got %d", puffinSpeculativeTailBytes, len(puffinBytes))
	}
	putMemBytes(t, rawStore, "dvs/large.puffin", puffinBytes)

	mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil)
	tasks := []FileScanTask{
		{
			DataFilePath: "s3://lake/f0.parquet", RecordCount: 1_000_000, SequenceNumber: 1,
			DeletionVector: &DeletionVectorRef{
				FilePath: "s3://lake/dvs/large.puffin", FileSizeBytes: int64(len(puffinBytes)),
				ContentOffset: offs[0][0], ContentSizeInBytes: offs[0][1],
				Cardinality: 30000, ReferencedDataFile: "s3://lake/f0.parquet",
			},
		},
		{
			DataFilePath: "s3://lake/f1.parquet", RecordCount: 1_000_000, SequenceNumber: 1,
			DeletionVector: &DeletionVectorRef{
				FilePath: "s3://lake/dvs/large.puffin", FileSizeBytes: int64(len(puffinBytes)),
				ContentOffset: offs[1][0], ContentSizeInBytes: offs[1][1],
				Cardinality: 30000, ReferencedDataFile: "s3://lake/f1.parquet",
			},
		},
		{
			DataFilePath: "s3://lake/f2.parquet", RecordCount: 1_000_000, SequenceNumber: 1,
			DeletionVector: &DeletionVectorRef{
				FilePath: "s3://lake/dvs/large.puffin", FileSizeBytes: int64(len(puffinBytes)),
				ContentOffset: offs[2][0], ContentSizeInBytes: offs[2][1],
				Cardinality: 30000, ReferencedDataFile: "s3://lake/f2.parquet",
			},
		},
	}

	got, err := LoadPositionDeletes(ctx, store, "lake", "", mc, tasks, nil)
	if err != nil {
		t.Fatalf("LoadPositionDeletes cold: %v", err)
	}
	if !got["s3://lake/f0.parquet"].Equal(bm0) || !got["s3://lake/f1.parquet"].Equal(bm1) || !got["s3://lake/f2.parquet"].Equal(bm2) {
		t.Fatal("decoded bitmaps mismatch")
	}
	// With FileSizeBytes known: 0 HEADs, 0 full GETs, and at most 1 tail GET + 1 GET per blob outside tail (<= 4).
	if store.heads.Load() != 0 || store.gets.Load() != 0 || store.getRanges.Load() > 4 {
		t.Fatalf("unexpected cold I/O: heads=%d gets=%d ranges=%d", store.heads.Load(), store.gets.Load(), store.getRanges.Load())
	}

	// Warm query: 0 S3 calls of any kind!
	rangesBefore := store.getRanges.Load()
	gotWarm, err := LoadPositionDeletes(ctx, store, "lake", "", mc, tasks, nil)
	if err != nil {
		t.Fatalf("LoadPositionDeletes warm: %v", err)
	}
	if store.getRanges.Load() != rangesBefore || store.heads.Load() != 0 || store.gets.Load() != 0 {
		t.Fatalf("expected 0 warm S3 calls, got delta ranges=%d", store.getRanges.Load()-rangesBefore)
	}
	if !gotWarm["s3://lake/f0.parquet"].Equal(bm0) {
		t.Fatal("warm bitmap mismatch")
	}
}

func TestEqualityDeletePartitionTupleEdgeCases(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Unit-level checks on decimal two's-complement & float signed-zero helpers.
	if !decimalBytesEqual([]byte{0xF9}, []byte{0xFF, 0xF9}) {
		t.Fatal("-7 (1-byte) must equal -7 (2-byte)")
	}
	if !decimalBytesEqual([]byte{0x08}, []byte{0x00, 0x08}) {
		t.Fatal("+8 (1-byte) must equal +8 (2-byte)")
	}
	if !decimalBytesEqual([]byte{0x00}, []byte{0x00, 0x00, 0x00}) {
		t.Fatal("0 (1-byte) must equal 0 (3-byte)")
	}
	if !decimalBytesEqual([]byte{0x80}, []byte{0xFF, 0x80}) {
		t.Fatal("-128 (1-byte) must equal -128 (2-byte)")
	}
	if decimalBytesEqual([]byte{0x00, 0x80}, []byte{0x80}) {
		t.Fatal("+128 (2-byte) must NOT equal -128 (1-byte)")
	}
	if decimalBytesEqual([]byte{0xFF, 0x7F}, []byte{0x7F}) {
		t.Fatal("-129 (2-byte) must NOT equal +127 (1-byte)")
	}
	if partitionValueEqual([]byte{0x08}, []byte{0x00, 0x08}, false) {
		t.Fatal("non-decimal binary/fixed values must NOT ignore leading zero bytes")
	}
	negZero := math.Copysign(0, -1)
	if floatValuesEqual(negZero, 0.0) {
		t.Fatal("-0.0 and +0.0 must be distinct Iceberg partition values")
	}
	if !floatValuesEqual(negZero, float64(float32(negZero))) {
		t.Fatal("float32(-0.0) promoted to float64 must equal float64(-0.0)")
	}
	if !floatValuesEqual(math.NaN(), math.NaN()) {
		t.Fatal("NaN must equal NaN for Iceberg partition matching")
	}

	type eqRow struct {
		ID int64 `parquet:"id"`
	}
	eqSchema := parquet.NewSchema("eq", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
	})
	eqBytes := writeTestParquetBytes(t, []eqRow{{ID: 7}}, eqSchema)
	dataBytes := writeTestParquetBytes(t, []eqRow{{ID: 7}, {ID: 8}}, eqSchema)

	mlSchema := `{
		"type":"record","name":"manifest_file","fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"manifest_length","type":"long"},
			{"name":"partition_spec_id","type":"int"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"}
		]
	}`

	makeManifestSchema := func(partFieldJSON string) string {
		return fmt.Sprintf(`{
			"type":"record","name":"manifest_entry","fields":[
				{"name":"status","type":"int"},
				{"name":"sequence_number","type":["null","long"]},
				{"name":"data_file","type":{"type":"record","name":"r2","fields":[
					{"name":"content","type":"int"},
					{"name":"file_path","type":"string"},
					{"name":"file_format","type":"string"},
					{"name":"partition","type":{"type":"record","name":"r102","fields":[%s]}},
					{"name":"record_count","type":"long"},
					{"name":"file_size_in_bytes","type":"long"},
					{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
				]}}
			]
		}`, partFieldJSON)
	}

	cases := []struct {
		name          string
		partSpecName  string
		oldSchemaType string
		newSchemaType string
		oldAvroField  string
		newAvroField  string
		oldAvroKey    string
		newAvroKey    string
		valA          any
		valB          any
		delValA       any
	}{
		{
			name:          "signed-zero",
			partSpecName:  "p",
			oldSchemaType: "double",
			newSchemaType: "double",
			oldAvroField:  `{"name":"p","field-id":1000,"type":["null","double"]}`,
			newAvroField:  `{"name":"p","field-id":1000,"type":["null","double"]}`,
			oldAvroKey:    "p",
			newAvroKey:    "p",
			valA:          negZero,
			valB:          0.0,
			delValA:       negZero,
		},
		{
			name:          "decimal-widen",
			partSpecName:  "p",
			oldSchemaType: "decimal(2, 1)",
			newSchemaType: "decimal(4, 1)",
			oldAvroField:  `{"name":"p","field-id":1000,"type":["null",{"type":"fixed","name":"fixed_1","size":1,"logicalType":"decimal","precision":2,"scale":1}]}`,
			newAvroField:  `{"name":"p","field-id":1000,"type":["null",{"type":"fixed","name":"fixed_2","size":2,"logicalType":"decimal","precision":4,"scale":1}]}`,
			oldAvroKey:    "p",
			newAvroKey:    "p",
			valA:          []byte{0xF9},       // -0.7 in 1-byte two's complement
			valB:          []byte{0x08},       // +0.8 in 1-byte two's complement
			delValA:       []byte{0xFF, 0xF9}, // -0.7 in 2-byte two's complement
		},
		{
			name:          "avro-sanitized-field-id",
			partSpecName:  "p-name",
			oldSchemaType: "string",
			newSchemaType: "string",
			oldAvroField:  `{"name":"p_x2Dname","field-id":1000,"type":["null","string"]}`,
			newAvroField:  `{"name":"p_x2Dname","field-id":1000,"type":["null","string"]}`,
			oldAvroKey:    "p_x2Dname",
			newAvroKey:    "p_x2Dname",
			valA:          "a",
			valB:          "b",
			delValA:       "a",
		},
		{
			name:          "avro-aliases-without-field-id",
			partSpecName:  "p-name",
			oldSchemaType: "string",
			newSchemaType: "string",
			oldAvroField:  `{"name":"p_x2Dname","aliases":["p-name"],"type":["null","string"]}`,
			newAvroField:  `{"name":"p_x2Dname","aliases":["p-name"],"type":["null","string"]}`,
			oldAvroKey:    "p_x2Dname",
			newAvroKey:    "p_x2Dname",
			valA:          "a",
			valB:          "b",
			delValA:       "a",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := objstore.NewMemStore()
			bucket := "eq-" + tc.name
			putMemBytes(t, store, "tbl/data/a.parquet", dataBytes)
			putMemBytes(t, store, "tbl/data/b.parquet", dataBytes)
			putMemBytes(t, store, "tbl/data/equality-a.parquet", eqBytes)

			mData, err := encodeAvroOCF(makeManifestSchema(tc.oldAvroField), "null", []map[string]any{
				{
					"status": int32(1), "sequence_number": int64(1),
					"data_file": map[string]any{
						"content": int32(0), "file_path": "s3://" + bucket + "/tbl/data/a.parquet",
						"file_format": "PARQUET", "partition": map[string]any{tc.oldAvroKey: tc.valA},
						"record_count": int64(2), "file_size_in_bytes": int64(len(dataBytes)), "equality_ids": nil,
					},
				},
				{
					"status": int32(1), "sequence_number": int64(1),
					"data_file": map[string]any{
						"content": int32(0), "file_path": "s3://" + bucket + "/tbl/data/b.parquet",
						"file_format": "PARQUET", "partition": map[string]any{tc.oldAvroKey: tc.valB},
						"record_count": int64(2), "file_size_in_bytes": int64(len(dataBytes)), "equality_ids": nil,
					},
				},
			})
			if err != nil {
				t.Fatalf("encode mData: %v", err)
			}
			mDel, err := encodeAvroOCF(makeManifestSchema(tc.newAvroField), "null", []map[string]any{
				{
					"status": int32(1), "sequence_number": int64(2),
					"data_file": map[string]any{
						"content": int32(2), "file_path": "s3://" + bucket + "/tbl/data/equality-a.parquet",
						"file_format": "PARQUET", "partition": map[string]any{tc.newAvroKey: tc.delValA},
						"record_count": int64(1), "file_size_in_bytes": int64(len(eqBytes)), "equality_ids": []int32{1},
					},
				},
			})
			if err != nil {
				t.Fatalf("encode mDel: %v", err)
			}
			putMemBytes(t, store, "tbl/metadata/m-data.avro", mData)
			putMemBytes(t, store, "tbl/metadata/m-deletes.avro", mDel)

			ml100, err := encodeAvroOCF(mlSchema, "null", []map[string]any{
				{"manifest_path": "s3://" + bucket + "/tbl/metadata/m-data.avro", "manifest_length": int64(len(mData)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
			})
			if err != nil {
				t.Fatal(err)
			}
			ml200, err := encodeAvroOCF(mlSchema, "null", []map[string]any{
				{"manifest_path": "s3://" + bucket + "/tbl/metadata/m-data.avro", "manifest_length": int64(len(mData)), "partition_spec_id": int32(0), "content": int32(0), "sequence_number": int64(1)},
				{"manifest_path": "s3://" + bucket + "/tbl/metadata/m-deletes.avro", "manifest_length": int64(len(mDel)), "partition_spec_id": int32(0), "content": int32(1), "sequence_number": int64(2)},
			})
			if err != nil {
				t.Fatal(err)
			}
			putMemBytes(t, store, "tbl/metadata/snap-100.avro", ml100)
			putMemBytes(t, store, "tbl/metadata/snap-200.avro", ml200)

			metaRaw, _ := json.Marshal(map[string]any{
				"format-version":      2,
				"table-uuid":          "uuid-" + tc.name,
				"location":            "s3://" + bucket + "/tbl",
				"current-schema-id":   1,
				"current-snapshot-id": 200,
				"default-spec-id":     0,
				"schemas": []map[string]any{
					{
						"schema-id": 0, "type": "struct",
						"fields": []map[string]any{
							{"id": 1, "name": "id", "required": true, "type": "long"},
							{"id": 2, "name": "p", "required": true, "type": tc.oldSchemaType},
							{"id": 3, "name": "marker", "required": true, "type": "string"},
						},
					},
					{
						"schema-id": 1, "type": "struct",
						"fields": []map[string]any{
							{"id": 1, "name": "id", "required": true, "type": "long"},
							{"id": 2, "name": "p", "required": true, "type": tc.newSchemaType},
							{"id": 3, "name": "marker", "required": true, "type": "string"},
						},
					},
				},
				"partition-specs": []map[string]any{{
					"spec-id": 0,
					"fields": []map[string]any{
						{"source-id": 2, "field-id": 1000, "name": tc.partSpecName, "transform": "identity"},
					},
				}},
				"snapshots": []map[string]any{
					{"snapshot-id": 100, "sequence-number": 1, "schema-id": 0, "manifest-list": "s3://" + bucket + "/tbl/metadata/snap-100.avro"},
					{"snapshot-id": 200, "sequence-number": 2, "schema-id": 1, "manifest-list": "s3://" + bucket + "/tbl/metadata/snap-200.avro"},
				},
			})
			putMemBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
			putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

			// Verify PlanScan (DirectS3Catalog) attaches equality delete ONLY to a.parquet.
			snap200, err := (&DirectS3Catalog{Store: store, Bucket: bucket}).LoadTable(ctx, TableIdent{Location: "s3://" + bucket + "/tbl"}, LoadOptions{SnapshotID: 200})
			if err != nil {
				t.Fatal(err)
			}
			tasks, _, err := PlanScan(ctx, snap200, store, bucket, "", nil, LoadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if len(tasks) != 2 {
				t.Fatalf("got %d tasks, want 2", len(tasks))
			}
			if len(tasks[0].EqDeleteFiles) != 1 || len(tasks[1].EqDeleteFiles) != 0 {
				t.Fatalf("PlanScan eq deletes mismatch: a=%d b=%d (want 1, 0)", len(tasks[0].EqDeleteFiles), len(tasks[1].EqDeleteFiles))
			}
			if _, ok := tasks[0].PartitionByName[tc.partSpecName]; !ok {
				t.Fatalf("expected canonical partition key %q in PartitionByName, got %+v", tc.partSpecName, tasks[0].PartitionByName)
			}

			// Verify AutoCatalog/IcebergCatalog parity on Snapshot 200 and Snapshot 100.
			autoCat := &AutoCatalog{Store: store, Bucket: bucket}
			files200, err := autoCat.ListFiles(ctx, "s3://"+bucket+"/tbl", 200)
			if err != nil {
				t.Fatal(err)
			}
			if !files200[0].HasEqualityDeletes || files200[1].HasEqualityDeletes {
				t.Fatalf("AutoCatalog snap200 eq deletes mismatch: a=%v b=%v (want true, false)",
					files200[0].HasEqualityDeletes, files200[1].HasEqualityDeletes)
			}
			files100, err := autoCat.ListFiles(ctx, "s3://"+bucket+"/tbl", 100)
			if err != nil {
				t.Fatal(err)
			}
			if files100[0].HasEqualityDeletes || files100[1].HasEqualityDeletes {
				t.Fatalf("AutoCatalog snap100 must have no equality deletes")
			}
		})
	}
}

func wrapRawRoaring64InDV1(roaringBytes []byte) []byte {
	payload := make([]byte, 0, 4+len(roaringBytes))
	payload = append(payload, dvMagicBytes[:]...)
	payload = append(payload, roaringBytes...)

	out := make([]byte, 0, 4+len(payload)+4)
	out = binary.BigEndian.AppendUint32(out, uint32(len(payload)))
	out = append(out, payload...)
	out = binary.BigEndian.AppendUint32(out, crc32.ChecksumIEEE(payload))

	return out
}

func wrapDV1InPuffinContainer(t *testing.T, refURI string, dvBlob []byte, cardinality int64) ([]byte, int64, int64) {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteString("PFA1")
	off := int64(buf.Len())
	buf.Write(dvBlob)
	length := int64(len(dvBlob))

	footerJSON, err := json.Marshal(map[string]any{
		"blobs": []map[string]any{{
			"type":              PuffinDeletionVectorBlobType,
			"snapshot-id":       1,
			"sequence-number":   2,
			"fields":            []int32{-1},
			"offset":            off,
			"length":            length,
			"compression-codec": "none",
			"properties": map[string]string{
				"referenced-data-file": refURI,
				"cardinality":          fmt.Sprintf("%d", cardinality),
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	buf.WriteString("PFA1")
	buf.Write(footerJSON)
	var tail [12]byte
	binary.LittleEndian.PutUint32(tail[0:4], uint32(len(footerJSON)))
	binary.LittleEndian.PutUint32(tail[4:8], 0)
	copy(tail[8:12], "PFA1")
	buf.Write(tail[:])

	return buf.Bytes(), off, length
}

func craftRoaring32Empty() []byte {
	var b []byte
	b = binary.LittleEndian.AppendUint32(b, 12346) // cookiePlain
	b = binary.LittleEndian.AppendUint32(b, 0)     // 0 containers

	return b
}

func craftRoaring32Array(containerKey uint16, vals []uint16) []byte {
	var b []byte
	b = binary.LittleEndian.AppendUint32(b, 12346) // cookiePlain
	b = binary.LittleEndian.AppendUint32(b, 1)     // 1 container
	b = binary.LittleEndian.AppendUint16(b, containerKey)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(vals)-1))
	b = binary.LittleEndian.AppendUint32(b, 16) // data offset
	for _, v := range vals {
		b = binary.LittleEndian.AppendUint16(b, v)
	}

	return b
}

func craftRoaring32Runs(containerKey uint16, card uint16, runs [][2]uint16) []byte {
	var b []byte
	b = binary.LittleEndian.AppendUint32(b, 12347) // cookieRuns with (1-1)<<16
	b = append(b, 0x01)                            // container 0 is runs
	b = binary.LittleEndian.AppendUint16(b, containerKey)
	b = binary.LittleEndian.AppendUint16(b, card-1)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(runs)))
	for _, r := range runs {
		b = binary.LittleEndian.AppendUint16(b, r[0])
		b = binary.LittleEndian.AppendUint16(b, r[1])
	}

	return b
}

func craftRoaring32Bitset(containerKey uint16, claimedCard uint16, setPositions []uint16) []byte {
	var b []byte
	b = binary.LittleEndian.AppendUint32(b, 12346) // cookiePlain
	b = binary.LittleEndian.AppendUint32(b, 1)     // 1 container
	b = binary.LittleEndian.AppendUint16(b, containerKey)
	b = binary.LittleEndian.AppendUint16(b, claimedCard-1)
	b = binary.LittleEndian.AppendUint32(b, 16) // data offset
	bitset := make([]byte, 8192)
	for _, p := range setPositions {
		bitset[p/8] |= 1 << (p % 8)
	}

	return append(b, bitset...)
}

func craftRoaring64Buckets(buckets []struct {
	key  uint32
	part []byte
}) []byte {
	var b []byte
	b = binary.LittleEndian.AppendUint64(b, uint64(len(buckets)))
	for _, bk := range buckets {
		b = binary.LittleEndian.AppendUint32(b, bk.key)
		b = append(b, bk.part...)
	}

	return b
}

func TestCraftedDeletionVectorRoaringValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const refURI = "s3://lake/tbl/data/a.parquet"

	type bucket struct {
		key  uint32
		part []byte
	}
	pack := func(bks ...bucket) []byte {
		raw := make([]struct {
			key  uint32
			part []byte
		}, len(bks))
		for i, bk := range bks {
			raw[i].key = bk.key
			raw[i].part = bk.part
		}

		return craftRoaring64Buckets(raw)
	}

	malformedCases := []struct {
		name        string
		roaringData []byte
		cardinality int64
	}{
		{
			name:        "unsorted_array_container_700_100_800",
			roaringData: pack(bucket{key: 0, part: craftRoaring32Array(0, []uint16{700, 100, 800})}),
			cardinality: 3,
		},
		{
			name: "unsorted_64bit_bucket_keys_1_0",
			roaringData: pack(
				bucket{key: 1, part: craftRoaring32Array(0, []uint16{5})},
				bucket{key: 0, part: craftRoaring32Array(0, []uint16{3})},
			),
			cardinality: 2,
		},
		{
			name:        "unsorted_run_intervals",
			roaringData: pack(bucket{key: 0, part: craftRoaring32Runs(0, 10, [][2]uint16{{20, 5}, {10, 3}})}),
			cardinality: 10,
		},
		{
			name:        "overlapping_run_intervals",
			roaringData: pack(bucket{key: 0, part: craftRoaring32Runs(0, 10, [][2]uint16{{10, 5}, {12, 3}})}),
			cardinality: 10,
		},
		{
			name:        "mismatched_bitset_popcount",
			roaringData: pack(bucket{key: 0, part: craftRoaring32Bitset(0, 5000, []uint16{1, 7, 64})}),
			cardinality: 5000,
		},
	}

	for _, tc := range malformedCases {
		t.Run(tc.name, func(t *testing.T) {
			dvBlob := wrapRawRoaring64InDV1(tc.roaringData)
			if _, err := ParseDeletionVectorV1(dvBlob); !errors.Is(err, ErrInvalidDeletionVector) {
				t.Fatalf("ParseDeletionVectorV1: got %v, want ErrInvalidDeletionVector", err)
			}

			puffinBytes, off, length := wrapDV1InPuffinContainer(t, refURI, dvBlob, tc.cardinality)
			if _, err := ReadPuffinDeletionVectors(puffinBytes, "lake"); !errors.Is(err, ErrInvalidDeletionVector) {
				t.Fatalf("ReadPuffinDeletionVectors: got %v, want ErrInvalidDeletionVector", err)
			}

			store := objstore.NewMemStore()
			putMemBytes(t, store, "tbl/data/bad.puffin", puffinBytes)
			_, err := LoadDeletionVector(ctx, store, "lake", "", nil, &DeletionVectorRef{
				FilePath:               "s3://lake/tbl/data/bad.puffin",
				FileSizeBytes:          int64(len(puffinBytes)),
				ContentOffset:          off,
				ContentSizeInBytes:     length,
				Cardinality:            tc.cardinality,
				HasCardinality:         true,
				ReferencedDataFile:     refURI,
				DataFileRecordCount:    100_000,
				HasDataFileRecordCount: true,
			}, nil)
			if !errors.Is(err, ErrInvalidDeletionVector) {
				t.Fatalf("LoadDeletionVector: got %v, want ErrInvalidDeletionVector", err)
			}
		})
	}

	t.Run("empty_32bit_bucket_all_empty_card_0", func(t *testing.T) {
		dvBlob := wrapRawRoaring64InDV1(pack(bucket{key: 0, part: craftRoaring32Empty()}))
		bm, err := ParseDeletionVectorV1(dvBlob)
		if err != nil {
			t.Fatalf("ParseDeletionVectorV1 empty bucket: %v", err)
		}
		if !bm.IsEmpty() || bm.Count() != 0 {
			t.Fatalf("expected empty bitmap, got %v (count=%d)", bm, bm.Count())
		}

		puffinBytes, off, length := wrapDV1InPuffinContainer(t, refURI, dvBlob, 0)
		dvs, err := ReadPuffinDeletionVectors(puffinBytes, "lake")
		if err != nil {
			t.Fatalf("ReadPuffinDeletionVectors empty bucket: %v", err)
		}
		if got := dvs[refURI]; got == nil || !got.IsEmpty() {
			t.Fatalf("expected empty bitmap for %s, got %v", refURI, got)
		}

		store := objstore.NewMemStore()
		putMemBytes(t, store, "tbl/data/empty.puffin", puffinBytes)
		for _, recs := range []int64{0, 1200} {
			loaded, err := LoadDeletionVector(ctx, store, "lake", "", nil, &DeletionVectorRef{
				FilePath:               "s3://lake/tbl/data/empty.puffin",
				FileSizeBytes:          int64(len(puffinBytes)),
				ContentOffset:          off,
				ContentSizeInBytes:     length,
				Cardinality:            0,
				HasCardinality:         true,
				ReferencedDataFile:     refURI,
				DataFileRecordCount:    recs,
				HasDataFileRecordCount: true,
			}, nil)
			if err != nil || loaded == nil || !loaded.IsEmpty() {
				t.Fatalf("LoadDeletionVector(recs=%d): bm=%v err=%v", recs, loaded, err)
			}
		}
	})

	t.Run("empty_32bit_bucket_key0_before_valid_key1_java_iceberg", func(t *testing.T) {
		const highPos = (uint64(1) << 32) | 7
		dvBlob := wrapRawRoaring64InDV1(pack(
			bucket{key: 0, part: craftRoaring32Empty()},
			bucket{key: 1, part: craftRoaring32Array(0, []uint16{7})},
		))
		bm, err := ParseDeletionVectorV1(dvBlob)
		if err != nil {
			t.Fatalf("ParseDeletionVectorV1 Java empty key0 bucket: %v", err)
		}
		if bm.Count() != 1 || !bm.Contains(highPos) || bm.Contains(7) {
			t.Fatalf("unexpected decoded bitmap: %v (count=%d)", bm, bm.Count())
		}

		puffinBytes, off, length := wrapDV1InPuffinContainer(t, refURI, dvBlob, 1)
		store := objstore.NewMemStore()
		putMemBytes(t, store, "tbl/data/java-high.puffin", puffinBytes)

		// Valid when DataFileRecordCount > highPos.
		loaded, err := LoadDeletionVector(ctx, store, "lake", "", nil, &DeletionVectorRef{
			FilePath:               "s3://lake/tbl/data/java-high.puffin",
			FileSizeBytes:          int64(len(puffinBytes)),
			ContentOffset:          off,
			ContentSizeInBytes:     length,
			Cardinality:            1,
			HasCardinality:         true,
			ReferencedDataFile:     refURI,
			DataFileRecordCount:    int64(highPos) + 1,
			HasDataFileRecordCount: true,
		}, nil)
		if err != nil || !loaded.Equal(goaring64.Of(highPos)) {
			t.Fatalf("LoadDeletionVector valid highPos: bm=%v err=%v", loaded, err)
		}

		// Rejected when DataFileRecordCount <= highPos.
		_, err = LoadDeletionVector(ctx, store, "lake", "", nil, &DeletionVectorRef{
			FilePath:               "s3://lake/tbl/data/java-high.puffin",
			FileSizeBytes:          int64(len(puffinBytes)),
			ContentOffset:          off,
			ContentSizeInBytes:     length,
			Cardinality:            1,
			HasCardinality:         true,
			ReferencedDataFile:     refURI,
			DataFileRecordCount:    1200,
			HasDataFileRecordCount: true,
		}, nil)
		if !errors.Is(err, ErrInvalidDeletionVector) {
			t.Fatalf("LoadDeletionVector out-of-bounds highPos: got %v, want ErrInvalidDeletionVector", err)
		}
	})

	t.Run("nil_bitmap_encoding_and_cached_pos_delete_immutability", func(t *testing.T) {
		rawNil, offsNil, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
			{ReferencedDataFile: refURI, SnapshotID: 1, SequenceNumber: 1, Bitmap: nil},
		})
		if err != nil || len(offsNil) != 1 {
			t.Fatalf("EncodePuffinDeletionVectors nil bitmap: err=%v", err)
		}
		dvs, err := ReadPuffinDeletionVectors(rawNil, "lake")
		if err != nil || dvs[refURI] == nil || !dvs[refURI].IsEmpty() {
			t.Fatalf("ReadPuffinDeletionVectors nil bitmap: dvs=%v err=%v", dvs, err)
		}

		// Merging two v2 positional delete Parquet files must not mutate MetadataCache entries.
		type posDelRow struct {
			FilePath string `parquet:"file_path"`
			Pos      int64  `parquet:"pos"`
		}
		posSchema := parquet.NewSchema("pos_del", parquet.Group{
			"file_path": parquet.FieldID(parquet.String(), 2147483546),
			"pos":       parquet.FieldID(parquet.Int(64), 2147483545),
		})
		store := objstore.NewMemStore()
		putMemBytes(t, store, "tbl/data/pos1.parquet", writeTestParquetBytes(t, []posDelRow{
			{FilePath: refURI, Pos: 1},
		}, posSchema))
		putMemBytes(t, store, "tbl/data/pos2.parquet", writeTestParquetBytes(t, []posDelRow{
			{FilePath: refURI, Pos: 5},
		}, posSchema))

		mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil)
		merged, err := LoadPositionDeletes(ctx, store, "lake", "", mc, []FileScanTask{{
			DataFilePath:   refURI,
			RecordCount:    10,
			SequenceNumber: 1,
			PosDeleteFiles: []DeleteFileRef{
				{FilePath: "s3://lake/tbl/data/pos1.parquet", SequenceNumber: 2, Content: 1},
				{FilePath: "s3://lake/tbl/data/pos2.parquet", SequenceNumber: 3, Content: 1},
			},
		}}, nil)
		if err != nil || !merged[refURI].Equal(goaring64.Of(1, 5)) {
			t.Fatalf("merged pos deletes = %v, err = %v", merged[refURI], err)
		}

		// Subsequent query where only pos1 applies (e.g. snapshot at seq 2 / data at seq 2)
		// must still observe {1} from MetadataCache without {5} leaked into it!
		single, err := LoadPositionDeletes(ctx, store, "lake", "", mc, []FileScanTask{{
			DataFilePath:   refURI,
			RecordCount:    10,
			SequenceNumber: 1,
			PosDeleteFiles: []DeleteFileRef{
				{FilePath: "s3://lake/tbl/data/pos1.parquet", SequenceNumber: 2, Content: 1},
			},
		}}, nil)
		if err != nil || !single[refURI].Equal(goaring64.Of(1)) {
			t.Fatalf("cached pos1 bitmap was mutated: got %v, err=%v", single[refURI], err)
		}
	})
}
