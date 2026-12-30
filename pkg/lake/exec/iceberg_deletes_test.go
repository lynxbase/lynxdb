package lakeexec_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/lynxbase/goaring/goaring64"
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

func TestIcebergV3MultiBlobDVAndMetadataRejection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	const bucket = "dv-lake"

	type idRow struct {
		ID int64 `parquet:"id"`
	}
	pqSchema := parquet.NewSchema("root", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
	})
	writeIDs := func(start, count int64) []byte {
		rows := make([]idRow, count)
		for i := range count {
			rows[i] = idRow{ID: start + i}
		}
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[idRow](&buf, pqSchema)
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	// Two 1,200-row Parquet files: a.parquet has IDs 0..1199, b.parquet has IDs 1200..2399.
	aBytes := writeIDs(0, 1200)
	bBytes := writeIDs(1200, 1200)
	aMeta := putBytes(t, store, "tbl/data/a.parquet", aBytes)
	bMeta := putBytes(t, store, "tbl/data/b.parquet", bBytes)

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
		{"s3://dv-lake/tbl/data/a.parquet", aMeta},
		{"s3://dv-lake/tbl/data/b.parquet", bMeta},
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

	bmA := goaring64.Of(0, 1, 599, 600, 1199)
	bmB := goaring64.Of(0, 2, 600, 701, 1199)
	puffinBytes, offs, err := catalog.EncodePuffinDeletionVectors([]catalog.PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://dv-lake/tbl/data/a.parquet", SnapshotID: 200, SequenceNumber: 2, Bitmap: bmA},
		{ReferencedDataFile: "s3://dv-lake/tbl/data/b.parquet", SnapshotID: 200, SequenceNumber: 2, Bitmap: bmB},
	})
	if err != nil {
		t.Fatal(err)
	}
	putBytes(t, store, "tbl/data/packed.puffin", puffinBytes)

	mSchema := `{"type":"record","name":"manifest_entry","fields":[
		{"name":"status","type":"int"},
		{"name":"sequence_number","type":"long"},
		{"name":"data_file","type":{"type":"record","name":"r2","fields":[
			{"name":"content","type":"int"},
			{"name":"file_path","type":"string"},
			{"name":"file_format","type":"string"},
			{"name":"record_count","type":"long"},
			{"name":"file_size_in_bytes","type":"long"},
			{"name":"referenced_data_file","type":["null","string"]},
			{"name":"content_offset","type":["null","long"]},
			{"name":"content_size_in_bytes","type":["null","long"]}
		]}}
	]}`
	encData := func(seq int64, path string, recs, sz int64) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, 0)
		b = appendAvroStr(b, path)
		b = appendAvroStr(b, "PARQUET")
		b = binary.AppendVarint(b, recs)
		b = binary.AppendVarint(b, sz)
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, 0)

		return b
	}
	encDV := func(seq int64, path, ref string, card, sz, off, length int64) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, 1)
		b = appendAvroStr(b, path)
		b = appendAvroStr(b, "PUFFIN")
		b = binary.AppendVarint(b, card)
		b = binary.AppendVarint(b, sz)
		b = binary.AppendVarint(b, 1)
		b = appendAvroStr(b, ref)
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, off)
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, length)

		return b
	}
	mlSchema := `{"type":"record","name":"manifest_file","fields":[
		{"name":"manifest_path","type":"string"},
		{"name":"manifest_length","type":"long"},
		{"name":"partition_spec_id","type":"int"},
		{"name":"content","type":"int"},
		{"name":"sequence_number","type":"long"}
	]}`
	encML := func(path string, length, content, seq int64) []byte {
		var b []byte
		b = appendAvroStr(b, path)
		b = binary.AppendVarint(b, length)
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, content)
		b = binary.AppendVarint(b, seq)

		return b
	}

	mData := writeMinimalAvroOCF(mSchema, [][]byte{
		encData(1, "s3://dv-lake/tbl/data/a.parquet", 1200, int64(len(aBytes))),
		encData(1, "s3://dv-lake/tbl/data/b.parquet", 1200, int64(len(bBytes))),
	})
	mDel := writeMinimalAvroOCF(mSchema, [][]byte{
		encDV(2, "s3://dv-lake/tbl/data/packed.puffin", "s3://dv-lake/tbl/data/a.parquet", 5, int64(len(puffinBytes)), offs[0][0], offs[0][1]),
		encDV(2, "s3://dv-lake/tbl/data/packed.puffin", "s3://dv-lake/tbl/data/b.parquet", 5, int64(len(puffinBytes)), offs[1][0], offs[1][1]),
	})
	putBytes(t, store, "tbl/metadata/m-data.avro", mData)
	putBytes(t, store, "tbl/metadata/m-del.avro", mDel)

	putBytes(t, store, "tbl/metadata/snap-100.avro", writeMinimalAvroOCF(mlSchema, [][]byte{
		encML("s3://dv-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 1),
	}))
	putBytes(t, store, "tbl/metadata/snap-200.avro", writeMinimalAvroOCF(mlSchema, [][]byte{
		encML("s3://dv-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 1),
		encML("s3://dv-lake/tbl/metadata/m-del.avro", int64(len(mDel)), 1, 2),
	}))

	metaRaw, _ := json.Marshal(map[string]any{
		"format-version":      3,
		"table-uuid":          "v3-dv-exec",
		"location":            "s3://dv-lake/tbl",
		"current-schema-id":   0,
		"current-snapshot-id": 200,
		"default-spec-id":     0,
		"schemas": []map[string]any{{
			"schema-id": 0, "type": "struct",
			"fields": []map[string]any{{"id": 1, "name": "id", "required": true, "type": "long"}},
		}},
		"partition-specs": []map[string]any{{"spec-id": 0, "fields": []map[string]any{}}},
		"snapshots": []map[string]any{
			{"snapshot-id": 100, "sequence-number": 1, "schema-id": 0, "manifest-list": "s3://dv-lake/tbl/metadata/snap-100.avro"},
			{"snapshot-id": 200, "sequence-number": 2, "schema-id": 0, "manifest-list": "s3://dv-lake/tbl/metadata/snap-200.avro"},
		},
	})
	putBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
	putBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

	deletedIDs := map[int64]bool{
		0: true, 1: true, 599: true, 600: true, 1199: true,
		1200: true, 1202: true, 1800: true, 1901: true, 2399: true,
	}
	want200 := make([]int64, 0, 2390)
	want100 := make([]int64, 0, 2400)
	for id := range int64(2400) {
		want100 = append(want100, id)
		if !deletedIDs[id] {
			want200 = append(want200, id)
		}
	}

	queries := []struct {
		name    string
		q       string
		dialect query.Dialect
	}{
		{"SQL", "SELECT id FROM main ORDER BY id", query.DialectSQL},
		{"PPL", "source=main | fields id | sort id", query.DialectPPL},
	}

	for _, snapTC := range []struct {
		name    string
		snapID  int64
		wantIDs []int64
	}{
		{"snap200_dv", 0, want200},
		{"snap100_timetravel", 100, want100},
	} {
		for _, noSidecar := range []bool{true, false} {
			for _, q := range queries {
				mode := "sidecar"
				if noSidecar {
					mode = "raw"
				}
				t.Run(fmt.Sprintf("%s/%s/%s", snapTC.name, mode, q.name), func(t *testing.T) {
					src := &lakeexec.LakeSource{
						Catalog:         &catalog.AutoCatalog{Store: store, Bucket: bucket},
						Registry:        reg,
						SourceStore:     store,
						IndexStore:      idxStore,
						TableURI:        "s3://dv-lake/tbl/",
						SnapshotID:      snapTC.snapID,
						DisableSidecars: noSidecar,
						Metrics:         lakeexec.NewMetrics(nil),
					}
					res, err := exec.RunLake(ctx, src, compileLakeQuery(t, q.q, q.dialect), exec.Options{Workers: 2})
					if err != nil {
						t.Fatalf("RunLake: %v", err)
					}
					if res.Rows != len(snapTC.wantIDs) {
						t.Fatalf("got %d rows, want %d", res.Rows, len(snapTC.wantIDs))
					}
					for i, want := range snapTC.wantIDs {
						if got := res.Value(i, 0).Int; got != want {
							t.Fatalf("row %d: got id=%d, want %d", i, got, want)
						}
					}
				})
			}
		}
	}

	// Negative mutated-manifest tests: cardinality, length, and wrong-target offset MUST fail.
	for _, mut := range []struct {
		name    string
		card    int64
		off, sz int64
		fmtVer  int
		wantErr error
	}{
		{"bad_cardinality", 6, offs[0][0], offs[0][1], 3, catalog.ErrInvalidDeletionVector},
		{"bad_length", 5, offs[0][0], offs[0][1] + 1, 3, catalog.ErrInvalidDeletionVector},
		{"wrong_target_offset", 5, offs[1][0], offs[1][1], 3, catalog.ErrInvalidDeletionVector},
		{"unsupported_format_v4", 5, offs[0][0], offs[0][1], 4, catalog.ErrUnsupportedFormatVersion},
	} {
		t.Run("reject/"+mut.name, func(t *testing.T) {
			badStore := objstore.NewMemStore()
			putBytes(t, badStore, "tbl/data/a.parquet", aBytes)
			putBytes(t, badStore, "tbl/data/b.parquet", bBytes)
			putBytes(t, badStore, "tbl/data/packed.puffin", puffinBytes)
			putBytes(t, badStore, "tbl/metadata/m-data.avro", mData)
			badDel := writeMinimalAvroOCF(mSchema, [][]byte{
				encDV(2, "s3://dv-lake/tbl/data/packed.puffin", "s3://dv-lake/tbl/data/a.parquet", mut.card, int64(len(puffinBytes)), mut.off, mut.sz),
				encDV(2, "s3://dv-lake/tbl/data/packed.puffin", "s3://dv-lake/tbl/data/b.parquet", 5, int64(len(puffinBytes)), offs[1][0], offs[1][1]),
			})
			putBytes(t, badStore, "tbl/metadata/m-del.avro", badDel)
			putBytes(t, badStore, "tbl/metadata/snap-200.avro", writeMinimalAvroOCF(mlSchema, [][]byte{
				encML("s3://dv-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 1),
				encML("s3://dv-lake/tbl/metadata/m-del.avro", int64(len(badDel)), 1, 2),
			}))
			badMeta, _ := json.Marshal(map[string]any{
				"format-version": mut.fmtVer, "table-uuid": "bad-dv", "location": "s3://dv-lake/tbl",
				"current-schema-id": 0, "current-snapshot-id": 200, "default-spec-id": 0,
				"schemas":         []map[string]any{{"schema-id": 0, "type": "struct", "fields": []map[string]any{{"id": 1, "name": "id", "required": true, "type": "long"}}}},
				"partition-specs": []map[string]any{{"spec-id": 0, "fields": []map[string]any{}}},
				"snapshots":       []map[string]any{{"snapshot-id": 200, "sequence-number": 2, "schema-id": 0, "manifest-list": "s3://dv-lake/tbl/metadata/snap-200.avro"}},
			})
			putBytes(t, badStore, "tbl/metadata/v1.metadata.json", badMeta)
			putBytes(t, badStore, "tbl/metadata/version-hint.text", []byte("1\n"))

			src := &lakeexec.LakeSource{
				Catalog:         &catalog.AutoCatalog{Store: badStore, Bucket: bucket},
				SourceStore:     badStore,
				TableURI:        "s3://dv-lake/tbl/",
				DisableSidecars: true,
				Metrics:         lakeexec.NewMetrics(nil),
			}
			_, err := exec.RunLake(ctx, src, compileLakeQuery(t, "SELECT id FROM main ORDER BY id", query.DialectSQL), exec.Options{Workers: 1})
			if !errors.Is(err, mut.wantErr) {
				t.Fatalf("expected error %v, got %v", mut.wantErr, err)
			}
		})
	}
}

func TestIcebergEqualityDeleteSignedZeroDecimalWidenAndAvroAlias(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	type rowDouble struct {
		ID     int64   `parquet:"id"`
		P      float64 `parquet:"p"`
		Marker string  `parquet:"marker"`
	}
	type rowDecimal struct {
		ID     int64    `parquet:"id"`
		P      [16]byte `parquet:"p"`
		Marker string   `parquet:"marker"`
	}
	type rowString struct {
		ID     int64  `parquet:"id"`
		P      string `parquet:"p"`
		Marker string `parquet:"marker"`
	}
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

	negZero := math.Copysign(0, -1)
	doubleSchema := parquet.NewSchema("root", parquet.Group{
		"id":     parquet.FieldID(parquet.Int(64), 1),
		"p":      parquet.FieldID(parquet.Leaf(parquet.DoubleType), 2),
		"marker": parquet.FieldID(parquet.String(), 3),
	})
	writeDouble := func(p float64, marker string) []byte {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[rowDouble](&buf, doubleSchema)
		if _, err := w.Write([]rowDouble{{ID: 7, P: p, Marker: marker}, {ID: 8, P: p, Marker: marker}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	decSchema := parquet.NewSchema("root", parquet.Group{
		"id":     parquet.FieldID(parquet.Int(64), 1),
		"p":      parquet.FieldID(parquet.Decimal(1, 2, parquet.FixedLenByteArrayType(16)), 2),
		"marker": parquet.FieldID(parquet.String(), 3),
	})
	var decNeg7, decPos8 [16]byte
	for i := range decNeg7 {
		decNeg7[i] = 0xFF
	}
	decNeg7[15] = 0xF9 // -0.7
	decPos8[15] = 0x08 // +0.8
	writeDecimal := func(p [16]byte, marker string) []byte {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[rowDecimal](&buf, decSchema)
		if _, err := w.Write([]rowDecimal{{ID: 7, P: p, Marker: marker}, {ID: 8, P: p, Marker: marker}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	strSchema := parquet.NewSchema("root", parquet.Group{
		"id":     parquet.FieldID(parquet.Int(64), 1),
		"p":      parquet.FieldID(parquet.String(), 2),
		"marker": parquet.FieldID(parquet.String(), 3),
	})
	writeString := func(p, marker string) []byte {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[rowString](&buf, strSchema)
		if _, err := w.Write([]rowString{{ID: 7, P: p, Marker: marker}, {ID: 8, P: p, Marker: marker}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	mlSchema := `{"type":"record","name":"manifest_file","fields":[
		{"name":"manifest_path","type":"string"},
		{"name":"manifest_length","type":"long"},
		{"name":"partition_spec_id","type":"int"},
		{"name":"content","type":"int"},
		{"name":"sequence_number","type":"long"}
	]}`
	encML := func(path string, length, content, seq int64) []byte {
		var b []byte
		b = appendAvroStr(b, path)
		b = binary.AppendVarint(b, length)
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, content)
		b = binary.AppendVarint(b, seq)

		return b
	}
	makeEntrySchema := func(partFieldJSON string) string {
		return fmt.Sprintf(`{"type":"record","name":"manifest_entry","fields":[
			{"name":"status","type":"int"},
			{"name":"sequence_number","type":"long"},
			{"name":"data_file","type":{"type":"record","name":"r2","fields":[
				{"name":"content","type":"int"},
				{"name":"file_path","type":"string"},
				{"name":"file_format","type":"string"},
				{"name":"partition","type":{"type":"record","name":"r102","fields":[%s]}},
				{"name":"record_count","type":"long"},
				{"name":"file_size_in_bytes","type":"long"},
				{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
			]}}
		]}`, partFieldJSON)
	}
	encEntry := func(seq, content int64, path string, encPart []byte, recs, sz int64, eqIDs []int32) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, content)
		b = appendAvroStr(b, path)
		b = appendAvroStr(b, "PARQUET")
		b = append(b, encPart...)
		b = binary.AppendVarint(b, recs)
		b = binary.AppendVarint(b, sz)
		if len(eqIDs) == 0 {
			b = binary.AppendVarint(b, 0)
		} else {
			b = binary.AppendVarint(b, 1)
			b = binary.AppendVarint(b, int64(len(eqIDs)))
			for _, id := range eqIDs {
				b = binary.AppendVarint(b, int64(id))
			}
			b = binary.AppendVarint(b, 0)
		}

		return b
	}
	encNullableDouble := func(v float64) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		var raw [8]byte
		binary.LittleEndian.PutUint64(raw[:], math.Float64bits(v))

		return append(b, raw[:]...)
	}
	encNullableFixed := func(raw []byte) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)

		return append(b, raw...)
	}
	encNullableStr := func(s string) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)

		return appendAvroStr(b, s)
	}

	cases := []struct {
		name         string
		partName     string
		typ0, typ1   string
		oldFieldJSON string
		newFieldJSON string
		aPQ, bPQ     []byte
		partA, partB []byte
		delPartA     []byte
	}{
		{
			name:         "signed-zero",
			partName:     "p",
			typ0:         "double",
			typ1:         "double",
			oldFieldJSON: `{"name":"p","field-id":1000,"type":["null","double"]}`,
			newFieldJSON: `{"name":"p","field-id":1000,"type":["null","double"]}`,
			aPQ:          writeDouble(negZero, "a"),
			bPQ:          writeDouble(0.0, "b"),
			partA:        encNullableDouble(negZero),
			partB:        encNullableDouble(0.0),
			delPartA:     encNullableDouble(negZero),
		},
		{
			name:         "decimal-widen",
			partName:     "p",
			typ0:         "decimal(2, 1)",
			typ1:         "decimal(4, 1)",
			oldFieldJSON: `{"name":"p","field-id":1000,"type":["null",{"type":"fixed","name":"fixed_1","size":1,"logicalType":"decimal","precision":2,"scale":1}]}`,
			newFieldJSON: `{"name":"p","field-id":1000,"type":["null",{"type":"fixed","name":"fixed_2","size":2,"logicalType":"decimal","precision":4,"scale":1}]}`,
			aPQ:          writeDecimal(decNeg7, "a"),
			bPQ:          writeDecimal(decPos8, "b"),
			partA:        encNullableFixed([]byte{0xF9}),
			partB:        encNullableFixed([]byte{0x08}),
			delPartA:     encNullableFixed([]byte{0xFF, 0xF9}),
		},
		{
			name:         "avro-alias",
			partName:     "p-name",
			typ0:         "string",
			typ1:         "string",
			oldFieldJSON: `{"name":"p_x2Dname","field-id":1000,"type":["null","string"]}`,
			newFieldJSON: `{"name":"p_x2Dname","field-id":1000,"type":["null","string"]}`,
			aPQ:          writeString("a", "a"),
			bPQ:          writeString("b", "b"),
			partA:        encNullableStr("a"),
			partB:        encNullableStr("b"),
			delPartA:     encNullableStr("a"),
		},
	}

	queries := []struct {
		name    string
		q       string
		dialect query.Dialect
	}{
		{"SQL", "SELECT id, marker FROM main ORDER BY marker, id", query.DialectSQL},
		{"PPL", "source=main | fields id, marker | sort marker, id", query.DialectPPL},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := objstore.NewMemStore()
			bucket := "eq-" + tc.name
			putBytes(t, store, "tbl/data/a.parquet", tc.aPQ)
			putBytes(t, store, "tbl/data/b.parquet", tc.bPQ)
			putBytes(t, store, "tbl/data/equality-a.parquet", eqBytes)

			mData := writeMinimalAvroOCF(makeEntrySchema(tc.oldFieldJSON), [][]byte{
				encEntry(1, 0, "s3://"+bucket+"/tbl/data/a.parquet", tc.partA, 2, int64(len(tc.aPQ)), nil),
				encEntry(1, 0, "s3://"+bucket+"/tbl/data/b.parquet", tc.partB, 2, int64(len(tc.bPQ)), nil),
			})
			mDel := writeMinimalAvroOCF(makeEntrySchema(tc.newFieldJSON), [][]byte{
				encEntry(2, 2, "s3://"+bucket+"/tbl/data/equality-a.parquet", tc.delPartA, 1, int64(len(eqBytes)), []int32{1}),
			})
			putBytes(t, store, "tbl/metadata/m-data.avro", mData)
			putBytes(t, store, "tbl/metadata/m-deletes.avro", mDel)
			putBytes(t, store, "tbl/metadata/snap-100.avro", writeMinimalAvroOCF(mlSchema, [][]byte{
				encML("s3://"+bucket+"/tbl/metadata/m-data.avro", int64(len(mData)), 0, 1),
			}))
			putBytes(t, store, "tbl/metadata/snap-200.avro", writeMinimalAvroOCF(mlSchema, [][]byte{
				encML("s3://"+bucket+"/tbl/metadata/m-data.avro", int64(len(mData)), 0, 1),
				encML("s3://"+bucket+"/tbl/metadata/m-deletes.avro", int64(len(mDel)), 1, 2),
			}))

			metaRaw, _ := json.Marshal(map[string]any{
				"format-version": 2, "table-uuid": "exec-" + tc.name, "location": "s3://" + bucket + "/tbl",
				"current-schema-id": 1, "current-snapshot-id": 200, "default-spec-id": 0,
				"schemas": []map[string]any{
					{
						"schema-id": 0, "type": "struct",
						"fields": []map[string]any{
							{"id": 1, "name": "id", "required": true, "type": "long"},
							{"id": 2, "name": "p", "required": true, "type": tc.typ0},
							{"id": 3, "name": "marker", "required": true, "type": "string"},
						},
					},
					{
						"schema-id": 1, "type": "struct",
						"fields": []map[string]any{
							{"id": 1, "name": "id", "required": true, "type": "long"},
							{"id": 2, "name": "p", "required": true, "type": tc.typ1},
							{"id": 3, "name": "marker", "required": true, "type": "string"},
						},
					},
				},
				"partition-specs": []map[string]any{{
					"spec-id": 0,
					"fields":  []map[string]any{{"source-id": 2, "field-id": 1000, "name": tc.partName, "transform": "identity"}},
				}},
				"snapshots": []map[string]any{
					{"snapshot-id": 100, "sequence-number": 1, "schema-id": 0, "manifest-list": "s3://" + bucket + "/tbl/metadata/snap-100.avro"},
					{"snapshot-id": 200, "sequence-number": 2, "schema-id": 1, "manifest-list": "s3://" + bucket + "/tbl/metadata/snap-200.avro"},
				},
			})
			putBytes(t, store, "tbl/metadata/v1.metadata.json", metaRaw)
			putBytes(t, store, "tbl/metadata/version-hint.text", []byte("1\n"))

			for _, snapTC := range []struct {
				snapID int64
				want   []string
			}{
				{100, []string{"(7,a)", "(8,a)", "(7,b)", "(8,b)"}},
				{200, []string{"(8,a)", "(7,b)", "(8,b)"}},
			} {
				for _, q := range queries {
					t.Run(fmt.Sprintf("snap%d/%s", snapTC.snapID, q.name), func(t *testing.T) {
						src := &lakeexec.LakeSource{
							Catalog:         &catalog.AutoCatalog{Store: store, Bucket: bucket},
							SourceStore:     store,
							TableURI:        "s3://" + bucket + "/tbl/",
							SnapshotID:      snapTC.snapID,
							DisableSidecars: true,
							Metrics:         lakeexec.NewMetrics(nil),
						}
						res, err := exec.RunLake(ctx, src, compileLakeQuery(t, q.q, q.dialect), exec.Options{Workers: 2})
						if err != nil {
							t.Fatalf("RunLake: %v", err)
						}
						idIdx, mIdx := -1, -1
						for i, c := range res.Columns {
							switch c.Name {
							case "id":
								idIdx = i
							case "marker":
								mIdx = i
							}
						}
						if idIdx < 0 || mIdx < 0 {
							t.Fatalf("missing id/marker cols: %+v", res.Columns)
						}
						got := make([]string, res.Rows)
						for r := range res.Rows {
							got[r] = fmt.Sprintf("(%d,%s)", res.Value(r, idIdx).Int, string(res.Value(r, mIdx).Bytes))
						}
						if len(got) != len(snapTC.want) {
							t.Fatalf("got %v, want %v", got, snapTC.want)
						}
						for i := range got {
							if got[i] != snapTC.want[i] {
								t.Fatalf("row %d: got %s, want %s (full: %v)", i, got[i], snapTC.want[i], got)
							}
						}
					})
				}
			}
		})
	}
}

type staticDeleteCatalog struct {
	files []catalog.LakeFile
}

func (c staticDeleteCatalog) ListFiles(_ context.Context, _ string, _ int64) ([]catalog.LakeFile, error) {
	return c.files, nil
}

func TestTier0Tier1Tier2PositionalDeleteFiltering(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()

	type logRow struct {
		Timestamp int64  `parquet:"_time,timestamp(nanosecond)"`
		ID        int64  `parquet:"id"`
		Body      string `parquet:"body"`
		Val       int64  `parquet:"val"`
	}

	const rowsPerFile = 8192 // 2 VBlocks of 4096 rows per file
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	reg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx",
		IndexPrefix:        "del/",
		KeyPrefix:          "del/",
		DeferManifestFlush: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Build two files with distinct delete patterns:
	// - File 0: scattered & consecutive deletes across both 4096-row VBlocks (including boundaries 0, 4095, 4096, 8191).
	// - File 1: scattered deletes in VBlock 0 and 100%-deleted VBlock 1 [4096..8191].
	var bd0 goaring64.Builder
	for _, p := range []uint64{0, 1, 2, 34, 68, 102, 4095, 4096, 4097, 8191} {
		bd0.Add(p)
	}
	for p := uint64(5); p < rowsPerFile; p += 19 {
		bd0.Add(p)
	}
	bm0 := bd0.Bitmap(nil)

	var bd1 goaring64.Builder
	for p := uint64(0); p < 4096; p += 23 {
		bd1.Add(p)
	}
	bd1.AddSpan(4096, rowsPerFile-1)
	bm1 := bd1.Bitmap(nil)

	bms := []*goaring64.Bitmap{bm0, bm1}
	var lakeFiles []catalog.LakeFile

	var (
		wantAllCount     int64
		wantAllSum       int64
		wantCommonCount  int64
		wantCommonSum    int64
		wantRareCount    int64
		wantRareSum      int64
		wantValGe10Count int64
		wantValGe10Sum   int64
	)

	for f := range 2 {
		rows := make([]logRow, rowsPerFile)
		for i := range rowsPerFile {
			id := int64(f*100_000 + i)
			body := fmt.Sprintf("ordinary event seq=%d", i)
			isCommon := i%34 == 0 // ~121 candidates per 4096-row VBlock (> 16 candidates!)
			isRare := i%900 == 7  // 5 candidates per 4096-row VBlock (<= 16 candidates!)
			switch {
			case isCommon && isRare:
				body = "commontok raretok event"
			case isCommon:
				body = "commontok batch event"
			case isRare:
				body = "raretok needle event"
			}
			val := int64(i % 25)
			rows[i] = logRow{
				Timestamp: baseTS + int64(f*rowsPerFile+i)*int64(time.Millisecond),
				ID:        id,
				Body:      body,
				Val:       val,
			}

			if !bms[f].Contains(uint64(i)) {
				wantAllCount++
				wantAllSum += id
				if isCommon {
					wantCommonCount++
					wantCommonSum += id
				}
				if isRare {
					wantRareCount++
					wantRareSum += id
				}
				if val >= 10 {
					wantValGe10Count++
					wantValGe10Sum += id
				}
			}
		}

		var buf bytes.Buffer
		w := parquet.NewGenericWriter[logRow](&buf, parquet.MaxRowsPerRowGroup(4096))
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprintf("tbl/f%d.parquet", f)
		meta := putBytes(t, srcStore, key, buf.Bytes())
		uri := "s3://del-lake/" + key
		task := indexer.Task{SourceURI: uri, SourceSize: meta.Size, SourceETag: meta.ETag}
		res, err := indexer.BuildSidecar(ctx, srcStore, idxStore, task, indexer.BuildOptions{
			IndexBucket:      "idx",
			IndexPrefix:      "del/",
			IndexKeyPrefix:   "del/",
			Registry:         reg,
			VBlockRows:       4096,
			MaxOverheadRatio: 10.0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := reg.Publish(ctx, task, res.Ref); err != nil {
			t.Fatal(err)
		}
		lakeFiles = append(lakeFiles, catalog.LakeFile{
			URI:               uri,
			Size:              meta.Size,
			ETag:              meta.ETag,
			PositionalDeletes: bms[f],
		})
	}
	if err := reg.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	cat := staticDeleteCatalog{files: lakeFiles}

	cases := []struct {
		name      string
		ppl       string
		wantCount int64
		wantSum   int64
		hasSum    bool
	}{
		// Tier 0 Rank count fast paths:
		{"tier0_total_count", "source=main | stats count() as cnt", wantAllCount, 0, false},
		{"tier0_word_count", "source=main | where match(body, 'commontok') | stats count() as cnt", wantCommonCount, 0, false},
		// Tier 1 hasCandidates && len(candA) > 16 (~121 candidates per VBlock) + deletes:
		{"tier1_gt16_candidates_sum", "source=main | where match(body, 'commontok') | stats count() as cnt, sum(id) as s", wantCommonCount, wantCommonSum, true},
		// Tier 1 hasCandidates && len(candA) <= 16 (5 candidates per VBlock) + deletes:
		{"tier1_le16_candidates_sum", "source=main | where match(body, 'raretok') | stats count() as cnt, sum(id) as s", wantRareCount, wantRareSum, true},
		// Tier 1 !hasCandidates (numeric predicate, no word narrowing) + ordered Cursor delete subtraction:
		{"tier1_no_candidates_numeric_filter", "source=main | where val >= 10 | stats count() as cnt, sum(id) as s", wantValGe10Count, wantValGe10Sum, true},
		{"tier1_no_candidates_unfiltered_sum", "source=main | stats count() as cnt, sum(id) as s", wantAllCount, wantAllSum, true},
	}

	for _, disableSidecars := range []bool{false, true} {
		mode := "tier0_tier1_sidecar"
		if disableSidecars {
			mode = "tier2_raw_fallback"
		}
		for _, workers := range []int{1, 2} {
			for _, tc := range cases {
				t.Run(fmt.Sprintf("%s/w%d/%s", mode, workers, tc.name), func(t *testing.T) {
					src := &lakeexec.LakeSource{
						Catalog:         cat,
						Registry:        reg,
						SourceStore:     srcStore,
						IndexStore:      idxStore,
						TableURI:        "s3://del-lake/tbl/",
						DisableSidecars: disableSidecars,
						Metrics:         lakeexec.NewMetrics(nil),
					}
					res, err := exec.RunLake(ctx, src, compileLakeQuery(t, tc.ppl, query.DialectPPL), exec.Options{Workers: workers})
					if err != nil {
						t.Fatalf("RunLake: %v", err)
					}
					if gotCnt := res.Value(0, 0).Int; gotCnt != tc.wantCount {
						t.Fatalf("count=%d, want %d", gotCnt, tc.wantCount)
					}
					if tc.hasSum {
						if gotSum := res.Value(0, 1).Int; gotSum != tc.wantSum {
							t.Fatalf("sum=%d, want %d", gotSum, tc.wantSum)
						}
					}
				})
			}
		}
	}
}
