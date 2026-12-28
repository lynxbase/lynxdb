package lakeexec_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	lakeexec "github.com/lynxbase/lynxdb/pkg/lake/exec"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func compileLakeQuery(t *testing.T, q string, dialect query.Dialect) exec.Node {
	t.Helper()
	c, err := query.CompileWith(q, query.Options{DefaultSource: "main", Dialect: dialect})
	if err != nil {
		t.Fatalf("compile %q (%v): %v", q, dialect, err)
	}
	node, err := irplan.Plan(c.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0).UTC()})
	if err != nil {
		t.Fatalf("irplan %q: %v", q, err)
	}

	return node
}

func writeMinimalAvroOCF(schemaJSON string, records [][]byte) []byte {
	var out []byte
	out = append(out, 'O', 'b', 'j', 0x01)
	out = binary.AppendVarint(out, 2)
	appendStr := func(s string) {
		out = binary.AppendVarint(out, int64(len(s)))
		out = append(out, s...)
	}
	appendStr("avro.schema")
	appendStr(schemaJSON)
	appendStr("avro.codec")
	appendStr("null")
	out = binary.AppendVarint(out, 0)
	syncMarker := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	out = append(out, syncMarker[:]...)
	var block []byte
	for _, r := range records {
		block = append(block, r...)
	}
	out = binary.AppendVarint(out, int64(len(records)))
	out = binary.AppendVarint(out, int64(len(block)))
	out = append(out, block...)
	out = append(out, syncMarker[:]...)

	return out
}

func appendAvroStr(b []byte, s string) []byte {
	b = binary.AppendVarint(b, int64(len(s)))

	return append(b, s...)
}

func TestIcebergEqualityDeletePartitionIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	const bucket = "eq-lake"

	type partRow struct {
		ID int64  `parquet:"id"`
		P  string `parquet:"p"`
	}
	dataSchema := parquet.NewSchema("root", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
		"p":  parquet.FieldID(parquet.String(), 2),
	})
	writeRows := func(rows []partRow) []byte {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[partRow](&buf, dataSchema)
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	aBytes := writeRows([]partRow{{ID: 7, P: "a"}, {ID: 8, P: "a"}})
	bBytes := writeRows([]partRow{{ID: 7, P: "b"}, {ID: 8, P: "b"}})
	aMeta := putBytes(t, store, "tbl/data/a.parquet", aBytes)
	bMeta := putBytes(t, store, "tbl/data/b.parquet", bBytes)

	type eqRow struct {
		ID int64 `parquet:"id"`
	}
	eqSchema := parquet.NewSchema("eq", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
	})
	var eqBuf bytes.Buffer
	eqW := parquet.NewGenericWriter[eqRow](&eqBuf, eqSchema)
	if _, err := eqW.Write([]eqRow{{ID: 7}}); err != nil {
		t.Fatal(err)
	}
	if err := eqW.Close(); err != nil {
		t.Fatal(err)
	}
	eqBytes := eqBuf.Bytes()
	putBytes(t, store, "tbl/data/equality-a.parquet", eqBytes)

	// Build .lxidx sidecars for both data files.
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
		{"s3://eq-lake/tbl/data/a.parquet", aMeta},
		{"s3://eq-lake/tbl/data/b.parquet", bMeta},
	} {
		task := indexer.Task{SourceURI: item.uri, SourceSize: item.meta.Size, SourceETag: item.meta.ETag}
		res, berr := indexer.BuildSidecar(ctx, store, idxStore, task, indexer.BuildOptions{
			IndexBucket:      "idx",
			IndexPrefix:      "tbl/",
			IndexKeyPrefix:   "tbl/",
			Registry:         reg,
			VBlockRows:       4096,
			MaxOverheadRatio: 10.0,
		})
		if berr != nil {
			t.Fatalf("build sidecar %s: %v", item.uri, berr)
		}
		if err := reg.Publish(ctx, task, res.Ref); err != nil {
			t.Fatal(err)
		}
	}
	if err := reg.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	mSchema := `{"type":"record","name":"manifest_entry","fields":[
		{"name":"status","type":"int"},
		{"name":"sequence_number","type":"long"},
		{"name":"data_file","type":{"type":"record","name":"r2","fields":[
			{"name":"content","type":"int"},
			{"name":"file_path","type":"string"},
			{"name":"file_format","type":"string"},
			{"name":"partition","type":{"type":"record","name":"r102","fields":[
				{"name":"p","type":"string"}
			]}},
			{"name":"record_count","type":"long"},
			{"name":"file_size_in_bytes","type":"long"},
			{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
		]}}
	]}`
	encEntry := func(seq int64, content int64, path, partP string, recs, sz int64, eqIDs []int32) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, content)
		b = appendAvroStr(b, path)
		b = appendAvroStr(b, "PARQUET")
		b = appendAvroStr(b, partP)
		b = binary.AppendVarint(b, recs)
		b = binary.AppendVarint(b, sz)
		if len(eqIDs) == 0 {
			b = binary.AppendVarint(b, 0) // union branch 0: null
		} else {
			b = binary.AppendVarint(b, 1) // union branch 1: array
			b = binary.AppendVarint(b, int64(len(eqIDs)))
			for _, id := range eqIDs {
				b = binary.AppendVarint(b, int64(id))
			}
			b = binary.AppendVarint(b, 0)
		}

		return b
	}

	mData := writeMinimalAvroOCF(mSchema, [][]byte{
		encEntry(1, 0, "s3://eq-lake/tbl/data/a.parquet", "a", 2, int64(len(aBytes)), nil),
		encEntry(1, 0, "s3://eq-lake/tbl/data/b.parquet", "b", 2, int64(len(bBytes)), nil),
	})
	mDel := writeMinimalAvroOCF(mSchema, [][]byte{
		encEntry(2, 2, "s3://eq-lake/tbl/data/equality-a.parquet", "a", 1, int64(len(eqBytes)), []int32{1}),
	})
	putBytes(t, store, "tbl/metadata/m-data.avro", mData)
	putBytes(t, store, "tbl/metadata/m-deletes.avro", mDel)

	mlSchema := `{"type":"record","name":"manifest_file","fields":[
		{"name":"manifest_path","type":"string"},
		{"name":"manifest_length","type":"long"},
		{"name":"partition_spec_id","type":"int"},
		{"name":"content","type":"int"},
		{"name":"sequence_number","type":"long"}
	]}`
	encML := func(path string, length, specID, content, seq int64) []byte {
		var b []byte
		b = appendAvroStr(b, path)
		b = binary.AppendVarint(b, length)
		b = binary.AppendVarint(b, specID)
		b = binary.AppendVarint(b, content)
		b = binary.AppendVarint(b, seq)

		return b
	}
	putBytes(t, store, "tbl/metadata/snap-100.avro", writeMinimalAvroOCF(mlSchema, [][]byte{
		encML("s3://eq-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 0, 1),
	}))
	putBytes(t, store, "tbl/metadata/snap-200.avro", writeMinimalAvroOCF(mlSchema, [][]byte{
		encML("s3://eq-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 0, 1),
		encML("s3://eq-lake/tbl/metadata/m-deletes.avro", int64(len(mDel)), 0, 1, 2),
	}))

	metaRaw, _ := json.Marshal(map[string]any{
		"format-version":      2,
		"table-uuid":          "eq-exec-uuid",
		"location":            "s3://eq-lake/tbl",
		"current-schema-id":   0,
		"current-snapshot-id": 200,
		"default-spec-id":     0,
		"schemas": []map[string]any{{
			"schema-id": 0, "type": "struct",
			"fields": []map[string]any{
				{"id": 1, "name": "id", "required": true, "type": "long"},
				{"id": 2, "name": "p", "required": true, "type": "string"},
			},
		}},
		"partition-specs": []map[string]any{{
			"spec-id": 0,
			"fields": []map[string]any{
				{"source-id": 2, "field-id": 1000, "name": "p", "transform": "identity"},
			},
		}},
		"snapshots": []map[string]any{
			{"snapshot-id": 100, "sequence-number": 1, "schema-id": 0, "manifest-list": "s3://eq-lake/tbl/metadata/snap-100.avro"},
			{"snapshot-id": 200, "sequence-number": 2, "schema-id": 0, "manifest-list": "s3://eq-lake/tbl/metadata/snap-200.avro"},
		},
	})
	putBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
	putBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

	extractPairs := func(res *exec.Result) []string {
		idIdx, pIdx := -1, -1
		for i, c := range res.Columns {
			switch c.Name {
			case "id":
				idIdx = i
			case "p":
				pIdx = i
			}
		}
		if idIdx < 0 || pIdx < 0 {
			t.Fatalf("missing id/p columns: %+v", res.Columns)
		}
		out := make([]string, res.Rows)
		for r := range res.Rows {
			out[r] = fmt.Sprintf("(%d,%s)", res.Value(r, idIdx).Int, string(res.Value(r, pIdx).Bytes))
		}

		return out
	}

	queries := []struct {
		name    string
		q       string
		dialect query.Dialect
	}{
		{"SQL", "SELECT id, p FROM main ORDER BY p, id", query.DialectSQL},
		{"PPL", "source=main | fields id, p | sort p, id", query.DialectPPL},
	}

	for _, tc := range []struct {
		name       string
		snapshotID int64
		wantRows   []string
		wantCount  int64
	}{
		{"current_snap200", 0, []string{"(8,a)", "(7,b)", "(8,b)"}, 3},
		{"older_snap100", 100, []string{"(7,a)", "(8,a)", "(7,b)", "(8,b)"}, 4},
	} {
		for _, noSidecar := range []bool{true, false} {
			for _, q := range queries {
				mode := "sidecar"
				if noSidecar {
					mode = "raw"
				}
				t.Run(fmt.Sprintf("%s/%s/%s", tc.name, mode, q.name), func(t *testing.T) {
					src := &lakeexec.LakeSource{
						Catalog:         &catalog.AutoCatalog{Store: store, Bucket: bucket},
						Registry:        reg,
						SourceStore:     store,
						IndexStore:      idxStore,
						TableURI:        "s3://eq-lake/tbl/",
						SnapshotID:      tc.snapshotID,
						DisableSidecars: noSidecar,
						Metrics:         lakeexec.NewMetrics(nil),
					}
					res, err := exec.RunLake(ctx, src, compileLakeQuery(t, q.q, q.dialect), exec.Options{Workers: 2})
					if err != nil {
						t.Fatalf("RunLake: %v", err)
					}
					got := extractPairs(res)
					if len(got) != len(tc.wantRows) {
						t.Fatalf("got rows %v, want %v", got, tc.wantRows)
					}
					for i := range got {
						if got[i] != tc.wantRows[i] {
							t.Fatalf("row %d = %s, want %s (full: %v)", i, got[i], tc.wantRows[i], got)
						}
					}

					// Verify count(*) matches exact surviving row count across Tier 0/1/2.
					cntRes, err := exec.RunLake(ctx, src, compileLakeQuery(t, "SELECT count(*) AS cnt FROM main", query.DialectSQL), exec.Options{Workers: 2})
					if err != nil {
						t.Fatalf("RunLake count: %v", err)
					}
					if gotCnt := cntRes.Value(0, 0).Int; gotCnt != tc.wantCount {
						t.Fatalf("count(*) = %d, want %d", gotCnt, tc.wantCount)
					}
				})
			}
		}
	}
}
