package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/lynxbase/parquet-go"
	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func putMemBytes(t *testing.T, store *objstore.MemStore, key string, data []byte) {
	t.Helper()
	if _, err := store.Put(context.Background(), key, bytes.NewReader(data), objstore.PutOptions{
		ContentLength: int64(len(data)),
	}); err != nil {
		t.Fatalf("put %q: %v", key, err)
	}
}

func TestS3PrefixCatalogAndHivePartitions(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemStore()
	putMemBytes(t, store, "logs/dt=2026-12-01/region=eu-north-1/part-0001.parquet", []byte("PAR1dummy1"))
	putMemBytes(t, store, "logs/dt=2026-12-01/region=us-east-1/part-0002.parquet", []byte("PAR1dummy2"))
	putMemBytes(t, store, "logs/dt=2026-12-01/_SUCCESS", []byte("ok"))
	putMemBytes(t, store, "logs/dt=2026-12-01/.hidden.parquet", []byte("PAR1hidden"))
	putMemBytes(t, store, "logs/dt=2026-12-01/empty.parquet", nil)
	putMemBytes(t, store, "logs/dt=2026-12-01/notes.txt", []byte("not parquet"))

	cat := &S3PrefixCatalog{Store: store, Bucket: "my-lake"}
	files, err := ResolveSnapshot(context.Background(), cat, "s3://my-lake/logs/", 0)
	if err != nil {
		t.Fatalf("ResolveSnapshot: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("got %d files, want 2: %+v", len(files), files)
	}
	if files[0].URI != "s3://my-lake/logs/dt=2026-12-01/region=eu-north-1/part-0001.parquet" {
		t.Fatalf("unexpected file[0].URI = %q", files[0].URI)
	}
	if files[0].PartitionValues["dt"] != "2026-12-01" || files[0].PartitionValues["region"] != "eu-north-1" {
		t.Fatalf("unexpected partition values: %+v", files[0].PartitionValues)
	}
	if files[0].ETag == "" || files[0].Size != 10 {
		t.Fatalf("unexpected size/etag: size=%d etag=%q", files[0].Size, files[0].ETag)
	}
}

func TestDeletionVectorV1RoundTripAndCorruptCRC(t *testing.T) {
	t.Parallel()
	bm := roaring64.New()
	bm.AddMany([]uint64{0, 5, 16383, 16384, 1_000_000, 1<<33 + 7})

	enc, err := EncodeDeletionVectorV1(bm)
	if err != nil {
		t.Fatalf("EncodeDeletionVectorV1: %v", err)
	}
	got, err := ParseDeletionVectorV1(enc)
	if err != nil {
		t.Fatalf("ParseDeletionVectorV1: %v", err)
	}
	if !got.Equals(bm) {
		t.Fatalf("bitmap mismatch: got card %d want %d", got.GetCardinality(), bm.GetCardinality())
	}

	// Flip a byte in the Roaring64 payload -> must fail CRC32 validation.
	corrupt := bytes.Clone(enc)
	corrupt[10] ^= 0xFF
	if _, err := ParseDeletionVectorV1(corrupt); !errors.Is(err, ErrInvalidDeletionVector) {
		t.Fatalf("expected ErrInvalidDeletionVector on corrupt CRC, got %v", err)
	}
}

func TestAvroOCFCodecs(t *testing.T) {
	t.Parallel()
	schema := `{
		"type":"record",
		"name":"manifest_file",
		"fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"},
			{"name":"note","type":["null","string"]}
		]
	}`
	recs := []map[string]any{
		{"manifest_path": "s3://b/m1.avro", "content": int32(0), "sequence_number": int64(1), "note": nil},
		{"manifest_path": "s3://b/m2.avro", "content": int32(1), "sequence_number": int64(2), "note": "del"},
	}

	for _, codec := range []string{"null", "deflate", "zstd"} {
		raw, err := encodeAvroOCF(schema, codec, recs)
		if err != nil {
			t.Fatalf("encode %s: %v", codec, err)
		}
		_, decoded, err := decodeAvroOCF(raw)
		if err != nil {
			t.Fatalf("decode %s: %v", codec, err)
		}
		if len(decoded) != 2 || decoded[0]["manifest_path"] != "s3://b/m1.avro" || decoded[1]["note"] != "del" {
			t.Fatalf("codec %s mismatch: %+v", codec, decoded)
		}
	}
}

func writeTestParquetBytes[T any](t *testing.T, rows []T, opts ...parquet.WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[T](&buf, opts...)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("write parquet: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet: %v", err)
	}

	return buf.Bytes()
}

func TestIcebergCatalogSchemaEvolutionAndDeletes(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemStore()
	bucket := "lake"

	type dataRow struct {
		ID   int64  `parquet:"id"`
		Body string `parquet:"msg"` // old physical name, renamed to "body" in Iceberg schema v2 (field ID 2)
	}
	dataSchema := parquet.NewSchema("root", parquet.Group{
		"id":  parquet.FieldID(parquet.Int(64), 1),
		"msg": parquet.FieldID(parquet.String(), 2),
	})
	d1Bytes := writeTestParquetBytes(t, []dataRow{{ID: 1, Body: "a"}, {ID: 2, Body: "b"}, {ID: 3, Body: "c"}}, dataSchema)
	d2Bytes := writeTestParquetBytes(t, []dataRow{{ID: 10, Body: "x"}, {ID: 11, Body: "y"}}, dataSchema)
	putMemBytes(t, store, "tbl/data/f1.parquet", d1Bytes)
	putMemBytes(t, store, "tbl/data/f2.parquet", d2Bytes)

	// Positional delete Parquet file targeting f1.parquet row 1 at sequence 2.
	type posDelRow struct {
		FilePath string `parquet:"file_path"`
		Pos      int64  `parquet:"pos"`
	}
	posSchema := parquet.NewSchema("pos_del", parquet.Group{
		"file_path": parquet.FieldID(parquet.String(), 2147483546),
		"pos":       parquet.FieldID(parquet.Int(64), 2147483545),
	})
	posDelBytes := writeTestParquetBytes(t, []posDelRow{
		{FilePath: "s3://lake/tbl/data/f1.parquet", Pos: 1},
	}, posSchema)
	putMemBytes(t, store, "tbl/data/pos-del-1.parquet", posDelBytes)

	// Iceberg v3 Puffin deletion-vector-v1 targeting f1.parquet rows {1, 2} at sequence 3
	// (conforming v3 writer: incorporates legacy v2 positional delete row 1 plus row 2).
	dvBM := roaring64.New()
	dvBM.AddMany([]uint64{1, 2})
	puffinBytes, dvOffs, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
		{
			ReferencedDataFile: "s3://lake/tbl/data/f1.parquet",
			SnapshotID:         100,
			SequenceNumber:     3,
			Bitmap:             dvBM,
		},
	})
	if err != nil {
		t.Fatalf("EncodePuffinDeletionVectors: %v", err)
	}
	putMemBytes(t, store, "tbl/data/dv-1.puffin", puffinBytes)

	// Equality delete Parquet file targeting id == 1 at sequence 2 (applies ONLY to f1 seq=1, NOT f2 seq=3).
	type eqDelRow struct {
		ID int64 `parquet:"id"`
	}
	eqSchema := parquet.NewSchema("eq_del", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
	})
	eqDelBytes := writeTestParquetBytes(t, []eqDelRow{{ID: 1}}, eqSchema)
	putMemBytes(t, store, "tbl/data/eq-del-1.parquet", eqDelBytes)

	// Encode data manifest & delete manifest as Avro OCF.
	manifestSchema := `{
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
	dataManifest, err := encodeAvroOCF(manifestSchema, "deflate", []map[string]any{
		{
			"status":          int32(1),
			"sequence_number": int64(1),
			"data_file": map[string]any{
				"content": int32(0), "file_path": "s3://lake/tbl/data/f1.parquet",
				"file_format": "PARQUET", "record_count": int64(3), "file_size_in_bytes": int64(len(d1Bytes)),
				"equality_ids": nil, "referenced_data_file": nil,
				"content_offset": nil, "content_size_in_bytes": nil,
			},
		},
		{
			"status":          int32(1),
			"sequence_number": int64(3),
			"data_file": map[string]any{
				"content": int32(0), "file_path": "s3://lake/tbl/data/f2.parquet",
				"file_format": "PARQUET", "record_count": int64(2), "file_size_in_bytes": int64(len(d2Bytes)),
				"equality_ids": nil, "referenced_data_file": nil,
				"content_offset": nil, "content_size_in_bytes": nil,
			},
		},
	})
	if err != nil {
		t.Fatalf("encode data manifest: %v", err)
	}
	putMemBytes(t, store, "tbl/metadata/m-data.avro", dataManifest)

	delManifest, err := encodeAvroOCF(manifestSchema, "zstd", []map[string]any{
		{
			"status":          int32(1),
			"sequence_number": int64(2),
			"data_file": map[string]any{
				"content": int32(1), "file_path": "s3://lake/tbl/data/pos-del-1.parquet",
				"file_format": "PARQUET", "record_count": int64(1), "file_size_in_bytes": int64(len(posDelBytes)),
				"equality_ids": nil, "referenced_data_file": nil,
				"content_offset": nil, "content_size_in_bytes": nil,
			},
		},
		{
			"status":          int32(1),
			"sequence_number": int64(3),
			"data_file": map[string]any{
				"content": int32(1), "file_path": "s3://lake/tbl/data/dv-1.puffin",
				"file_format": "PUFFIN", "record_count": int64(2), "file_size_in_bytes": int64(len(puffinBytes)),
				"equality_ids": nil, "referenced_data_file": "s3://lake/tbl/data/f1.parquet",
				"content_offset": dvOffs[0][0], "content_size_in_bytes": dvOffs[0][1],
			},
		},
		{
			"status":          int32(1),
			"sequence_number": int64(2),
			"data_file": map[string]any{
				"content": int32(2), "file_path": "s3://lake/tbl/data/eq-del-1.parquet",
				"file_format": "PARQUET", "record_count": int64(1), "file_size_in_bytes": int64(len(eqDelBytes)),
				"equality_ids": []int32{1}, "referenced_data_file": nil,
				"content_offset": nil, "content_size_in_bytes": nil,
			},
		},
	})
	if err != nil {
		t.Fatalf("encode delete manifest: %v", err)
	}
	putMemBytes(t, store, "tbl/metadata/m-del.avro", delManifest)

	manifestListSchema := `{
		"type":"record","name":"manifest_file","fields":[
			{"name":"manifest_path","type":"string"},
			{"name":"content","type":"int"},
			{"name":"sequence_number","type":"long"}
		]
	}`
	mlBytes, err := encodeAvroOCF(manifestListSchema, "null", []map[string]any{
		{"manifest_path": "s3://lake/tbl/metadata/m-data.avro", "content": int32(0), "sequence_number": int64(3)},
		{"manifest_path": "s3://lake/tbl/metadata/m-del.avro", "content": int32(1), "sequence_number": int64(3)},
	})
	if err != nil {
		t.Fatalf("encode manifest list: %v", err)
	}
	putMemBytes(t, store, "tbl/metadata/snap-100.avro", mlBytes)

	// Table metadata JSON with evolved schema renaming "msg" (field ID 2) -> "body".
	metaDoc := map[string]any{
		"format-version":      3,
		"table-uuid":          "test-uuid",
		"location":            "s3://lake/tbl",
		"current-schema-id":   1,
		"current-snapshot-id": 100,
		"schemas": []map[string]any{
			{
				"schema-id": 1,
				"type":      "struct",
				"fields": []map[string]any{
					{"id": 1, "name": "id", "required": true, "type": "long"},
					{"id": 2, "name": "body", "required": false, "type": "string"},
				},
			},
		},
		"snapshots": []map[string]any{
			{
				"snapshot-id":     100,
				"sequence-number": 3,
				"schema-id":       1,
				"manifest-list":   "s3://lake/tbl/metadata/snap-100.avro",
			},
		},
	}
	metaRaw, err := json.Marshal(metaDoc)
	if err != nil {
		t.Fatalf("marshal metadata: %v", err)
	}
	putMemBytes(t, store, "tbl/metadata/v2.metadata.json", metaRaw)
	putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("2\n"))

	cat := &AutoCatalog{Store: store, Bucket: bucket}
	files, err := ResolveSnapshot(context.Background(), cat, "s3://lake/tbl", 0)
	if err != nil {
		t.Fatalf("ResolveSnapshot: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("got %d files, want 2", len(files))
	}

	f1, f2 := files[0], files[1]
	if f1.FieldIDByName["body"] != 2 || f1.FieldIDByName["id"] != 1 {
		t.Fatalf("unexpected FieldIDByName: %+v", f1.FieldIDByName)
	}
	// f1 must have positional delete row 1 (Parquet) + row 2 (Puffin DV).
	if f1.PositionalDeletes == nil || !f1.PositionalDeletes.Contains(1) || !f1.PositionalDeletes.Contains(2) || f1.PositionalDeletes.GetCardinality() != 2 {
		t.Fatalf("unexpected f1 positional deletes: %v", f1.PositionalDeletes)
	}
	// f1 (seq=1) must have equality delete (seq=2 > 1); f2 (seq=3) must NOT (seq=2 < 3).
	if !f1.HasEqualityDeletes || len(f1.EqualityDeleteCols) != 1 || f1.EqualityDeleteCols[0] != 1 {
		t.Fatalf("expected equality deletes on f1, got %+v", f1)
	}
	if len(f1.EqualityDeleteSets) != 1 || len(f1.EqualityDeleteSets[0].Rows) != 1 || f1.EqualityDeleteSets[0].Rows[0][0].Int != 1 {
		t.Fatalf("unexpected equality delete rows: %+v", f1.EqualityDeleteSets)
	}
	if f2.HasEqualityDeletes || f2.PositionalDeletes != nil {
		t.Fatalf("expected no deletes on f2 (seq=3), got eq=%v pos=%v", f2.HasEqualityDeletes, f2.PositionalDeletes)
	}
}

func buildTestLZ4Puffin(t *testing.T, refURI string, compressedBlob []byte, cardinality string) ([]byte, int64, int64) {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteString(lxidx.PuffinMagic)
	off := int64(buf.Len())
	buf.Write(compressedBlob)
	length := int64(len(compressedBlob))

	props := map[string]string{
		"referenced-data-file": refURI,
	}
	if cardinality != "" {
		props["cardinality"] = cardinality
	}
	footerJSON, err := json.Marshal(lxidx.PuffinFileMetadata{
		Blobs: []lxidx.PuffinBlobMetadata{{
			Type:             PuffinDeletionVectorBlobType,
			SnapshotID:       1,
			SequenceNumber:   1,
			Fields:           []int32{-1},
			Offset:           off,
			Length:           length,
			CompressionCodec: "lz4",
			Properties:       props,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	buf.WriteString(lxidx.PuffinMagic)
	buf.Write(footerJSON)
	var tail [12]byte
	binary.LittleEndian.PutUint32(tail[0:4], uint32(len(footerJSON)))
	binary.LittleEndian.PutUint32(tail[4:8], 0)
	copy(tail[8:12], lxidx.PuffinMagic)
	buf.Write(tail[:])

	return buf.Bytes(), off, length
}

func TestDecodePuffinDVBlobBoundsOversizedLZ4(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const refURI = "s3://lake/tbl/data/f1.parquet"

	// 1. Valid small LZ4-compressed deletion-vector-v1 blob must decode cleanly.
	validBM := roaring64.New()
	validBM.Add(3)
	validBM.Add(17)
	validDV, err := EncodeDeletionVectorV1(validBM)
	if err != nil {
		t.Fatal(err)
	}
	var validLZ4 bytes.Buffer
	zw := lz4.NewWriter(&validLZ4)
	if _, err := zw.Write(validDV); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	validPuffin, validOff, validLen := buildTestLZ4Puffin(t, refURI, validLZ4.Bytes(), "2")
	dvs, err := ReadPuffinDeletionVectors(validPuffin, "lake")
	if err != nil {
		t.Fatalf("ReadPuffinDeletionVectors valid lz4: %v", err)
	}
	if got := dvs[refURI]; got == nil || !got.Contains(3) || !got.Contains(17) {
		t.Fatalf("unexpected decoded lz4 bitmap: %v", got)
	}
	store := objstore.NewMemStore()
	putMemBytes(t, store, "tbl/data/valid-lz4.puffin", validPuffin)
	loaded, err := LoadDeletionVector(ctx, store, "lake", "", NewMetadataCache(1<<20, nil, nil), &DeletionVectorRef{
		FilePath:           "s3://lake/tbl/data/valid-lz4.puffin",
		FileSizeBytes:      int64(len(validPuffin)),
		ReferencedDataFile: refURI,
		ContentOffset:      validOff,
		ContentSizeInBytes: validLen,
		Cardinality:        2,
		HasCardinality:     true,
	}, nil)
	if err != nil || loaded == nil || !loaded.Contains(3) || !loaded.Contains(17) {
		t.Fatalf("LoadDeletionVector valid lz4 failed: bm=%v err=%v", loaded, err)
	}

	// 2. Oversized LZ4 payload (64 MiB + 1 zero bytes -> ~256 KiB compressed) must fail with ErrInvalidDeletionVector.
	var bombLZ4 bytes.Buffer
	bzw := lz4.NewWriter(&bombLZ4)
	zeros := make([]byte, 1<<20)
	for range maxDecompressedDVBytes >> 20 {
		if _, err := bzw.Write(zeros); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := bzw.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	if err := bzw.Close(); err != nil {
		t.Fatal(err)
	}
	bombPuffin, bombOff, bombLen := buildTestLZ4Puffin(t, refURI, bombLZ4.Bytes(), "0")

	_, err = ReadPuffinDeletionVectors(bombPuffin, "lake")
	if !errors.Is(err, ErrInvalidDeletionVector) || !strings.Contains(err.Error(), "lz4 payload exceeds") {
		t.Fatalf("ReadPuffinDeletionVectors oversized lz4: got %v, want ErrInvalidDeletionVector", err)
	}

	putMemBytes(t, store, "tbl/data/bomb-lz4.puffin", bombPuffin)
	_, err = LoadDeletionVector(ctx, store, "lake", "", NewMetadataCache(1<<20, nil, nil), &DeletionVectorRef{
		FilePath:           "s3://lake/tbl/data/bomb-lz4.puffin",
		FileSizeBytes:      int64(len(bombPuffin)),
		ReferencedDataFile: refURI,
		ContentOffset:      bombOff,
		ContentSizeInBytes: bombLen,
		Cardinality:        0,
		HasCardinality:     true,
	}, nil)
	if !errors.Is(err, ErrInvalidDeletionVector) || !strings.Contains(err.Error(), "lz4 payload exceeds") {
		t.Fatalf("LoadDeletionVector oversized lz4: got %v, want ErrInvalidDeletionVector", err)
	}
}
