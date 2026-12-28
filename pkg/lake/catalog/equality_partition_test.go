package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/parquet-go"
)

func TestEqualityDeletePartitionScope(t *testing.T) {
	for _, tc := range []struct {
		name       string
		deleteSpec int32
		partition  any
		want       map[string]bool
		malformed  bool
	}{
		{"partition", 0, "a", map[string]bool{"a": true}, false},
		{"null", 0, nil, map[string]bool{"null": true}, false},
		{"global", 2, nil, map[string]bool{"a": true, "b": true, "null": true, "evolved": true, "unpartitioned": true}, false},
		{"malformed-field-ID", 0, "a", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := objstore.NewMemStore()
			uri := func(key string) string { return "s3://lake/tbl/" + key }
			putManifest := func(name string, spec int32, seq int64, content int32, files []map[string]any) map[string]any {
				t.Helper()
				fieldID := 1000 + spec
				if content == 1 && tc.malformed {
					fieldID = 9999
				}
				fields := fmt.Sprintf(`[{"name":"p","field-id":%d,"type":["null","string"]}]`, fieldID)
				if spec == 2 {
					fields = `[]`
				}
				schema := fmt.Sprintf(`{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int"},{"name":"sequence_number","type":["null","long"]},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int"},{"name":"file_path","type":"string"},{"name":"file_format","type":"string"},{"name":"partition","type":{"type":"record","name":"r102","fields":%s}},{"name":"record_count","type":"long"},{"name":"file_size_in_bytes","type":"long"},{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}]}}]}`, fields)
				raw, err := encodeAvroOCF(schema, "null", files)
				if err != nil {
					t.Fatal(err)
				}
				key := "metadata/" + name + ".avro"
				putMemBytes(t, store, "tbl/"+key, raw)
				return map[string]any{"manifest_path": uri(key), "partition_spec_id": spec, "content": content, "sequence_number": seq}
			}
			type row struct {
				ID int64 `parquet:"id"`
			}
			pqSchema := parquet.NewSchema("rows", parquet.Group{"id": parquet.FieldID(parquet.Int(64), 1)})
			makeFile := func(name string, spec int32, seq int64, content int32, p any) map[string]any {
				key := "data/" + name + ".parquet"
				bytes := writeTestParquetBytes(t, []row{{7}, {8}}, pqSchema)
				putMemBytes(t, store, "tbl/"+key, bytes)
				part := map[string]any{}
				if spec != 2 {
					part["p"] = p
				}
				var ids any
				if content == 2 {
					ids = []int32{1}
				}
				return map[string]any{"status": int32(1), "sequence_number": seq, "data_file": map[string]any{"content": content, "file_path": uri(key), "file_format": "PARQUET", "partition": part, "record_count": int64(2), "file_size_in_bytes": int64(len(bytes)), "equality_ids": ids}}
			}
			data := []map[string]any{
				putManifest("data", 0, 1, 0, []map[string]any{makeFile("a", 0, 1, 0, "a"), makeFile("b", 0, 1, 0, "b"), makeFile("null", 0, 1, 0, nil)}),
				putManifest("evolved", 1, 1, 0, []map[string]any{makeFile("evolved", 1, 1, 0, "a")}),
				putManifest("unpartitioned", 2, 1, 0, []map[string]any{makeFile("unpartitioned", 2, 1, 0, nil)}),
			}
			currentData := append([]map[string]any{}, data...)
			currentData = append(currentData, putManifest("same-sequence", 0, 2, 0, []map[string]any{makeFile("same-seq", 0, 2, 0, "a")}), putManifest("newer", 0, 3, 0, []map[string]any{makeFile("newer", 0, 3, 0, "a")}))
			del := putManifest("delete", tc.deleteSpec, 2, 1, []map[string]any{makeFile("delete", tc.deleteSpec, 2, 2, tc.partition)})
			mlSchema := `{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string"},{"name":"partition_spec_id","type":"int"},{"name":"content","type":"int"},{"name":"sequence_number","type":"long"}]}`
			for _, snap := range []struct {
				id      int64
				records []map[string]any
			}{{100, data}, {200, append(currentData, del)}} {
				raw, err := encodeAvroOCF(mlSchema, "null", snap.records)
				if err != nil {
					t.Fatal(err)
				}
				putMemBytes(t, store, fmt.Sprintf("tbl/metadata/snap-%d.avro", snap.id), raw)
			}
			meta := fmt.Sprintf(`{"format-version":2,"table-uuid":"scope-test","location":"s3://lake/tbl","current-schema-id":0,"current-snapshot-id":200,"default-spec-id":0,"schemas":[{"schema-id":0,"type":"struct","fields":[{"id":1,"name":"id","required":true,"type":"long"},{"id":2,"name":"p","required":false,"type":"string"}]}],"partition-specs":[{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,"name":"p","transform":"identity"}]},{"spec-id":1,"fields":[{"source-id":2,"field-id":1001,"name":"p","transform":"identity"}]},{"spec-id":2,"fields":[]}],"snapshots":[{"snapshot-id":100,"sequence-number":1,"manifest-list":%q},{"snapshot-id":200,"sequence-number":3,"manifest-list":%q}]}`, uri("metadata/snap-100.avro"), uri("metadata/snap-200.avro"))
			if !json.Valid([]byte(meta)) {
				t.Fatal("bad metadata")
			}
			putMemBytes(t, store, "tbl/metadata/v1.metadata.json", []byte(meta))
			putMemBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))
			cat := &AutoCatalog{Store: store, Bucket: "lake"}
			for _, sid := range []int64{100, 200} {
				t.Run(fmt.Sprintf("snapshot-%d", sid), func(t *testing.T) {
					want := func(path string) bool {
						for name := range tc.want {
							if path == uri("data/"+name+".parquet") {
								return sid == 200
							}
						}
						return false
					}
					files, err := cat.ListFiles(ctx, "s3://lake/tbl", sid)
					wantErr := tc.malformed && sid == 200
					wantFiles := 7
					if sid == 100 {
						wantFiles = 5
					}
					if wantErr {
						if err == nil || !strings.Contains(err.Error(), "equality delete") {
							t.Errorf("direct expected scope failure, got %v", err)
						}
					} else {
						if err != nil {
							t.Fatal(err)
						}
						if len(files) != wantFiles {
							t.Fatalf("direct got %d files", len(files))
						}
						for _, f := range files {
							if f.HasEqualityDeletes != want(f.URI) {
								t.Errorf("direct %s has deletes %v want %v", f.URI, f.HasEqualityDeletes, want(f.URI))
							}
						}
					}
					snap, err := ParseTableMetadata([]byte(meta), uri("metadata/v1.metadata.json"), sid)
					if err != nil {
						t.Fatal(err)
					}
					tasks, _, err := PlanScan(ctx, snap, store, "lake", "", nil, LoadOptions{})
					if wantErr {
						if err == nil || !strings.Contains(err.Error(), "equality delete") {
							t.Errorf("planner expected scope failure, got %v", err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					if len(tasks) != wantFiles {
						t.Fatalf("plan got %d tasks", len(tasks))
					}
					for _, f := range tasks {
						if (len(f.EqDeleteFiles) > 0) != want(f.DataFilePath) {
							t.Errorf("planned %s has %d deletes; want %v", f.DataFilePath, len(f.EqDeleteFiles), want(f.DataFilePath))
						}
					}
				})
			}
		})
	}
}

func TestEqualityDeletePartitionTupleValidation(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		del, data            map[string]any
		fields               []string
		spec, dataSpec       int32
		known, want, wantErr bool
	}{
		{"explicit null", map[string]any{"p": nil}, map[string]any{"p": nil}, []string{"p"}, 0, 0, true, true, false},
		{"missing delete field", nil, map[string]any{"p": nil}, []string{"p"}, 0, 0, true, false, true},
		{"wrong delete field", map[string]any{"q": nil}, map[string]any{"p": "a"}, []string{"p"}, 0, 0, true, false, true},
		{"missing data field", map[string]any{"p": nil}, nil, []string{"p"}, 0, 0, true, false, true},
		{"wrong data field", map[string]any{"p": "a"}, map[string]any{"q": "a"}, []string{"p"}, 0, 0, true, false, true},
		{"null vs string", map[string]any{"p": nil}, map[string]any{"p": "<nil>"}, []string{"p"}, 0, 0, true, false, false},
		{"int vs string", map[string]any{"p": int32(2)}, map[string]any{"p": "2"}, []string{"p"}, 0, 0, true, false, false},
		{"global", nil, map[string]any{"p": "a"}, nil, 1, 0, true, true, false},
		{"unknown spec", nil, nil, nil, 1, 0, false, false, true},
		{"missing spec", nil, nil, nil, -1, 0, true, false, true},
		{"missing data spec", map[string]any{"p": nil}, map[string]any{"p": nil}, []string{"p"}, 0, -1, true, false, true},
		{"evolved spec", map[string]any{"p": nil}, map[string]any{"p": nil}, []string{"p"}, 0, 1, true, false, false},
		{"binary equal", map[string]any{"p": []byte{0, 255}}, map[string]any{"p": []byte{0, 255}}, []string{"p"}, 0, 0, true, true, false},
		{"signed zero", map[string]any{"p": math.Copysign(0, -1)}, map[string]any{"p": float64(0)}, []string{"p"}, 0, 0, true, false, false},
		{"NaN payload", map[string]any{"p": math.NaN()}, map[string]any{"p": math.Float64frombits(0xfff8000000000002)}, []string{"p"}, 0, 0, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := equalityDeletePartitionMatches(tc.spec, tc.del, tc.dataSpec, tc.data, tc.fields, tc.known, len(tc.fields) == 0)
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("match=%v err=%v, want %v error=%v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestEqualityDeletePartitionFieldIDs(t *testing.T) {
	spec := equalitySpecFromFields([]icebergPartitionFieldRaw{{Name: "p", FieldID: 1000, Transform: "identity"}})
	for _, tc := range []struct {
		name     string
		avroName string
		id       int32
		wantErr  bool
	}{
		{"sanitized", "avro_encoded_p", 1000, false}, {"same name wrong ID", "p", 1001, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := map[string][]byte{"avro.schema": []byte(fmt.Sprintf(`{"type":"record","fields":[{"name":"data_file","type":{"type":"record","fields":[{"name":"partition","type":{"type":"record","fields":[{"name":%q,"field-id":%d,"type":"string"}]}}]}}]}`, tc.avroName, tc.id))}
			var raw any
			if err := json.Unmarshal(meta["avro.schema"], &raw); err != nil {
				t.Fatal(err)
			}
			schema, err := parseAvroSchema(raw, make(map[string]*avroSchema))
			if err != nil {
				t.Fatal(err)
			}
			ids := manifestPartitionFields(schema)
			tuple := spec.resolveTuple(map[string]any{tc.avroName: "a"}, ids)
			matched, err := equalityDeletePartitionMatches(0, tuple, 0, map[string]any{"p": "a"}, spec.fields, true, false)
			if (err != nil) != tc.wantErr || matched == tc.wantErr {
				t.Fatalf("matched=%v err=%v", matched, err)
			}
		})
	}
	void := equalitySpecFromFields([]icebergPartitionFieldRaw{{Name: "p", FieldID: 1000, Transform: "void"}})
	if !void.unpartitioned {
		t.Fatal("all-void spec not unpartitioned")
	}
	matched, err := equalityDeletePartitionMatches(0, map[string]any{"p": nil}, 1, map[string]any{"q": "b"}, void.fields, true, void.unpartitioned)
	if err != nil || !matched {
		t.Fatalf("void spec match=%v err=%v", matched, err)
	}
	for _, tc := range []struct {
		a, b any
		want bool
	}{{int32(2), int64(2), true}, {int32(-2), int64(2), false}, {float32(1.25), float64(1.25), true}, {float32(math.Copysign(0, -1)), float64(0), false}, {int64(2), float64(2), false}} {
		if got := partitionValueEqual(tc.a, tc.b); got != tc.want {
			t.Errorf("%T(%v) %T(%v): %v want %v", tc.a, tc.a, tc.b, tc.b, got, tc.want)
		}
	}
}

func TestEqualityDeleteDecimalPrecisionPromotion(t *testing.T) {
	spec := equalitySpecFromFields([]icebergPartitionFieldRaw{{Name: "p", FieldID: 1000, Transform: "identity"}})
	tuple := func(size int, logical string, value []byte) map[string]any {
		t.Helper()
		schema := fmt.Sprintf(`{"type":"record","name":"entry","fields":[{"name":"data_file","type":{"type":"record","name":"data","fields":[{"name":"partition","type":{"type":"record","name":"part","fields":[{"name":"p","field-id":1000,"type":["null",{"type":"fixed","name":"value","size":%d%s}]}]}}]}}]}`, size, logical)
		raw, err := encodeAvroOCF(schema, "null", []map[string]any{{"data_file": map[string]any{"partition": map[string]any{"p": value}}}})
		if err != nil {
			t.Fatal(err)
		}
		var avroSchema *avroSchema
		_, records, err := decodeAvroOCFWithSchema(raw, &avroSchema)
		if err != nil {
			t.Fatal(err)
		}
		return spec.resolveTuple(records[0]["data_file"].(map[string]any)["partition"].(map[string]any), manifestPartitionFields(avroSchema))
	}
	decimal1 := `,"logicalType":"decimal","precision":2,"scale":1`
	decimal2 := `,"logicalType":"decimal","precision":4,"scale":1`
	otherScale := `,"logicalType":"decimal","precision":4,"scale":2`
	for _, tc := range []struct {
		name, logical1, logical2 string
		old, new                 []byte
		want, wantErr            bool
	}{
		{"positive sign extension", decimal1, decimal2, []byte{0x07}, []byte{0, 7}, true, false},
		{"negative sign extension", decimal1, decimal2, []byte{0xf9}, []byte{0xff, 0xf9}, true, false},
		{"different signed decimal", decimal1, decimal2, []byte{0x07}, []byte{0xff, 0x07}, false, false},
		{"binary distinct", "", "", []byte{0x07}, []byte{0, 7}, false, false},
		{"decimal vs binary", decimal1, "", []byte{0x07}, []byte{0, 7}, false, true},
		{"different scale", decimal1, otherScale, []byte{0x07}, []byte{0, 7}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := tuple(len(tc.old), tc.logical1, tc.old), tuple(len(tc.new), tc.logical2, tc.new)
			got, err := equalityDeletePartitionMatches(0, a, 0, b, spec.fields, true, false)
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("match=%v err=%v; want %v error=%v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
