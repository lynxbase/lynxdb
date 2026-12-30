package parquetscan_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/goaring/goaring64"
	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetscan"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type nopCloseStore struct{ objstore.Store }

func (nopCloseStore) Close() error { return nil }

func putBytes(t *testing.T, store *objstore.MemStore, key string, data []byte) {
	t.Helper()
	if _, err := store.Put(context.Background(), key, bytes.NewReader(data), objstore.PutOptions{
		ContentLength: int64(len(data)),
	}); err != nil {
		t.Fatalf("put %q: %v", key, err)
	}
}

func writeGenericParquet[T any](t *testing.T, rows []T, opts ...parquet.WriterOption) []byte {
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

func runPPLOnSource(t *testing.T, ctx context.Context, src exec.ExternalSource, pplQuery string) *exec.Result {
	t.Helper()
	comp, err := query.Compile(pplQuery)
	if err != nil {
		t.Fatalf("compile %q: %v", pplQuery, err)
	}
	plan, err := irplan.Plan(comp.Plan, irplan.Options{Now: time.Now(), Ctx: ctx})
	if err != nil {
		t.Fatalf("irplan %q: %v", pplQuery, err)
	}
	res, err := exec.RunExternal(ctx, src, plan, exec.Options{Workers: 2})
	if err != nil {
		t.Fatalf("RunExternal %q: %v", pplQuery, err)
	}

	return res
}

func TestIcebergSchemaEvolutionInitialDefaultAndPromotions(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemStore()

	// Snapshot 1 data file (older schema):
	//   FieldID 1: id (int32 -> promoted to int64 in v2!)
	//   FieldID 2: msg (string -> renamed to "body" in v2!)
	//   FieldID 3: score (float32 -> promoted to float64 in v2!)
	//   FieldID 4: recycled (string -> DROPPED in v2; new "recycled" gets FieldID 6!)
	//   FieldID 5: amount (decimal(10, 2) -> widened to decimal(20, 2) in v2!)
	//   Missing: FieldID 6 ("recycled" new), FieldID 7 ("env" with v3 initial-default="prod"), FieldID 8 ("note" null default)
	type rowV1 struct {
		ID       int32   `parquet:"id"`
		Msg      string  `parquet:"msg"`
		Score    float32 `parquet:"score"`
		Recycled string  `parquet:"recycled"`
		Amount   int64   `parquet:"amount"`
	}
	schemaV1 := parquet.NewSchema("root", parquet.Group{
		"id":       parquet.FieldID(parquet.Int(32), 1),
		"msg":      parquet.FieldID(parquet.String(), 2),
		"score":    parquet.FieldID(parquet.Leaf(parquet.FloatType), 3),
		"recycled": parquet.FieldID(parquet.String(), 4),
		"amount":   parquet.FieldID(parquet.Decimal(2, 10, parquet.Int64Type), 5),
	})
	f1Bytes := writeGenericParquet(t, []rowV1{
		{ID: 1, Msg: "alpha", Score: 1.5, Recycled: "STALE_OLD_DATA", Amount: 1234},
		{ID: 2, Msg: "beta", Score: 2.5, Recycled: "STALE_OLD_DATA_2", Amount: 5678},
	}, schemaV1)
	putBytes(t, store, "wh/tbl/data/f1.parquet", f1Bytes)

	// Snapshot 2 data file (evolved v3 schema):
	//   FieldID 1: id (int64)
	//   FieldID 2: body (string)
	//   FieldID 3: score (float64)
	//   FieldID 5: amount (decimal(20, 2) stored as fixed_len_byte_array(16))
	//   FieldID 6: recycled (string, NEW FieldID 6)
	//   FieldID 7: env (string, explicit value "staging")
	//   FieldID 8: note (string, explicit value "v2row")
	type rowV2 struct {
		ID       int64    `parquet:"id"`
		Body     string   `parquet:"body"`
		Score    float64  `parquet:"score"`
		Amount   [16]byte `parquet:"amount"`
		Recycled string   `parquet:"recycled"`
		Env      string   `parquet:"env"`
		Note     string   `parquet:"note"`
	}
	schemaV2 := parquet.NewSchema("root", parquet.Group{
		"id":       parquet.FieldID(parquet.Int(64), 1),
		"body":     parquet.FieldID(parquet.String(), 2),
		"score":    parquet.FieldID(parquet.Leaf(parquet.DoubleType), 3),
		"amount":   parquet.FieldID(parquet.Decimal(2, 20, parquet.FixedLenByteArrayType(16)), 5),
		"recycled": parquet.FieldID(parquet.String(), 6),
		"env":      parquet.FieldID(parquet.String(), 7),
		"note":     parquet.FieldID(parquet.String(), 8),
	})
	var amt99 [16]byte
	binary.BigEndian.PutUint64(amt99[8:], 9950) // 99.50
	f2Bytes := writeGenericParquet(t, []rowV2{
		{ID: 3, Body: "gamma", Score: 3.5, Amount: amt99, Recycled: "FRESH_NEW", Env: "staging", Note: "v2row"},
	}, schemaV2)
	putBytes(t, store, "wh/tbl/data/f2.parquet", f2Bytes)

	metaJSON, err := json.Marshal(map[string]any{
		"format-version":      3,
		"table-uuid":          "evo-uuid",
		"location":            "s3://lake/wh/tbl",
		"current-schema-id":   1,
		"current-snapshot-id": 200,
		"schemas": []map[string]any{{
			"schema-id": 1,
			"type":      "struct",
			"fields": []map[string]any{
				{"id": 1, "name": "id", "required": true, "type": "long"},
				{"id": 2, "name": "body", "required": false, "type": "string"},
				{"id": 3, "name": "score", "required": false, "type": "double"},
				{"id": 5, "name": "amount", "required": false, "type": "decimal(20, 2)"},
				{"id": 6, "name": "recycled", "required": false, "type": "string"},
				{"id": 7, "name": "env", "required": false, "type": "string", "initial-default": "prod"},
				{"id": 8, "name": "note", "required": false, "type": "string"},
			},
		}},
		"snapshots": []map[string]any{{
			"snapshot-id":     200,
			"sequence-number": 2,
			"schema-id":       1,
			"manifest-list":   "s3://lake/wh/tbl/metadata/snap-200.avro",
		}},
	})
	if err != nil {
		t.Fatalf("marshal meta: %v", err)
	}
	snap, err := catalog.ParseTableMetadata(metaJSON, "s3://lake/wh/tbl/metadata/v2.metadata.json", 200)
	if err != nil {
		t.Fatalf("ParseTableMetadata: %v", err)
	}

	tasks := []catalog.FileScanTask{
		{DataFilePath: "s3://lake/wh/tbl/data/f1.parquet", FileSizeBytes: int64(len(f1Bytes)), RecordCount: 2, SequenceNumber: 1},
		{DataFilePath: "s3://lake/wh/tbl/data/f2.parquet", FileSizeBytes: int64(len(f2Bytes)), RecordCount: 1, SequenceNumber: 2},
	}

	src, err := parquetscan.OpenIceberg(context.Background(), tasks, snap, parquetscan.IcebergSourceOptions{
		Store:  store,
		Bucket: "lake",
	})
	if err != nil {
		t.Fatalf("OpenIceberg: %v", err)
	}
	defer func() { _ = src.Close() }()

	// 1. Verify full scan across both evolved files.
	res := runPPLOnSource(t, context.Background(), src, `source=t | fields id, body, score, amount, recycled, env, note | sort id`)
	if res.Rows != 3 {
		t.Fatalf("got %d rows, want 3", res.Rows)
	}
	colVal := func(row int, name string) exec.Value {
		for ci, c := range res.Columns {
			if c.Name == name {
				return res.Value(row, ci)
			}
		}
		t.Fatalf("missing col %q", name)

		return exec.Value{}
	}
	// Row 0 (from f1): id=1, body="alpha", score=1.5, amount="12.34", recycled=NULL (NOT STALE_OLD_DATA!), env="prod" (initial-default!), note=NULL.
	if colVal(0, "id").Int != 1 || string(colVal(0, "body").Bytes) != "alpha" || colVal(0, "score").Float != 1.5 {
		t.Fatalf("row 0 basic fields mismatch: id=%v body=%q score=%v", colVal(0, "id"), colVal(0, "body").Bytes, colVal(0, "score"))
	}
	if string(colVal(0, "amount").Bytes) != "12.34" {
		t.Fatalf("row 0 decimal promotion mismatch: got %v want 12.34", colVal(0, "amount"))
	}
	if colVal(0, "recycled").Kind != vec.KindNull && colVal(0, "recycled").Kind != exec.KindAny {
		t.Fatalf("row 0 recycled MUST be null (dropped+re-added FieldID 6 != old FieldID 4), got %v (%q)", colVal(0, "recycled").Kind, colVal(0, "recycled").Bytes)
	}
	if string(colVal(0, "env").Bytes) != "prod" {
		t.Fatalf("row 0 env MUST equal v3 initial-default 'prod', got %q", colVal(0, "env").Bytes)
	}
	// Row 2 (from f2): id=3, body="gamma", amount="99.50", recycled="FRESH_NEW", env="staging", note="v2row".
	if colVal(2, "id").Int != 3 || string(colVal(2, "body").Bytes) != "gamma" ||
		string(colVal(2, "amount").Bytes) != "99.50" || string(colVal(2, "recycled").Bytes) != "FRESH_NEW" ||
		string(colVal(2, "env").Bytes) != "staging" || string(colVal(2, "note").Bytes) != "v2row" {
		t.Fatalf("row 2 mismatch: id=%v body=%q amount=%q recycled=%q env=%q note=%q",
			colVal(2, "id"), colVal(2, "body").Bytes, colVal(2, "amount").Bytes, colVal(2, "recycled").Bytes, colVal(2, "env").Bytes, colVal(2, "note").Bytes)
	}

	// 2. Filter on renamed column ("body") AND initial-default column ("env = 'prod'").
	resFlt := runPPLOnSource(t, context.Background(), src, `source=t | where body = "beta" and env = "prod" | fields id, body, env`)
	if resFlt.Rows != 1 || resFlt.Value(0, 0).Int != 2 {
		t.Fatalf("expected 1 row (id=2) matching renamed+initial-default filter, got %d rows", resFlt.Rows)
	}

	// 3. Filter `env = "staging"` should prune f1 (whose initial-default is "prod") via RowGroup pruning!
	m := &parquetscan.ScanMetrics{}
	ctxM := parquetscan.WithMetrics(context.Background(), m)
	resStaging := runPPLOnSource(t, ctxM, src, `source=t | where env = "staging" | fields id`)
	if resStaging.Rows != 1 || resStaging.Value(0, 0).Int != 3 {
		t.Fatalf("expected only id=3 for env='staging', got %d rows", resStaging.Rows)
	}
	if m.RowGroupsPrunedStats.Load() < 1 {
		t.Fatalf("expected f1 row group pruned via initial-default mismatch, pruned=%d", m.RowGroupsPrunedStats.Load())
	}
}

func TestIcebergV2AndV3DeletesZeroStage2PayloadForDeletedRows(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemStore()

	// Write a 2-row-group Parquet file (RG 0: rows 0..3, RG 1: rows 4..7) with a
	// large payload column so we can assert deleted rows fetch 0 Stage 2 payload bytes!
	type dataRow struct {
		ID      int64  `parquet:"id"`
		Key     string `parquet:"key"`
		Payload string `parquet:"payload"`
	}
	dataSchema := parquet.NewSchema("root", parquet.Group{
		"id":      parquet.FieldID(parquet.Int(64), 1),
		"key":     parquet.FieldID(parquet.String(), 2),
		"payload": parquet.FieldID(parquet.String(), 3),
	})
	var buf bytes.Buffer
	pw := parquet.NewGenericWriter[dataRow](&buf, dataSchema, parquet.MaxRowsPerRowGroup(4))
	bigPad := string(bytes.Repeat([]byte("P"), 4096))
	rows := []dataRow{
		// RG 0 (positions 0..3): all 4 rows will be deleted via Puffin DV (0,1,2) + v2 pos delete (3)!
		{ID: 1, Key: "k1", Payload: "rg0-0-" + bigPad},
		{ID: 2, Key: "k2", Payload: "rg0-1-" + bigPad},
		{ID: 3, Key: "k3", Payload: "rg0-2-" + bigPad},
		{ID: 4, Key: "k4", Payload: "rg0-3-" + bigPad},
		// RG 1 (positions 4..7): row 4 deleted via v2 equality delete (key="k5"),
		// row 5 deleted via Puffin DV (pos 5), rows 6 and 7 survive!
		{ID: 5, Key: "k5", Payload: "rg1-4-" + bigPad},
		{ID: 6, Key: "k6", Payload: "rg1-5-" + bigPad},
		{ID: 7, Key: "k7", Payload: "rg1-6-" + bigPad},
		{ID: 8, Key: "k8", Payload: "rg1-7-" + bigPad},
	}
	if _, err := pw.Write(rows[:4]); err != nil {
		t.Fatalf("write rg0: %v", err)
	}
	if err := pw.Flush(); err != nil {
		t.Fatalf("flush rg0: %v", err)
	}
	if _, err := pw.Write(rows[4:]); err != nil {
		t.Fatalf("write rg1: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("close parquet: %v", err)
	}
	dataBytes := buf.Bytes()
	putBytes(t, store, "tbl/data/d1.parquet", dataBytes)

	// Puffin v3 deletion-vector-v1 deleting positions {0, 1, 2, 3, 5}
	// (conforming v3 writer: incorporates legacy v2 positional delete {3}).
	dvBM := goaring64.Of(0, 1, 2, 3, 5)
	puffinBytes, dvOffs, err := catalog.EncodePuffinDeletionVectors([]catalog.PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://lake/tbl/data/d1.parquet", SnapshotID: 10, SequenceNumber: 3, Bitmap: dvBM},
	})
	if err != nil {
		t.Fatalf("EncodePuffinDeletionVectors: %v", err)
	}
	putBytes(t, store, "tbl/data/dv.puffin", puffinBytes)

	// Iceberg v2 positional delete Parquet deleting position {3} at seq 2.
	type posDel struct {
		FilePath string `parquet:"file_path"`
		Pos      int64  `parquet:"pos"`
	}
	posSchema := parquet.NewSchema("pos", parquet.Group{
		"file_path": parquet.FieldID(parquet.String(), 2147483546),
		"pos":       parquet.FieldID(parquet.Int(64), 2147483545),
	})
	posBytes := writeGenericParquet(t, []posDel{
		{FilePath: "s3://lake/tbl/data/d1.parquet", Pos: 3},
	}, posSchema)
	putBytes(t, store, "tbl/data/pos-del.parquet", posBytes)

	// Iceberg v2 equality delete Parquet deleting key="k5" at seq 2 (> data seq 1)
	// and another equality delete at seq 1 (<= data seq 1 -> MUST NOT delete key="k7"!).
	type eqDel struct {
		Key string `parquet:"key"`
	}
	eqSchema := parquet.NewSchema("eq", parquet.Group{
		"key": parquet.FieldID(parquet.String(), 2),
	})
	eqBytesValid := writeGenericParquet(t, []eqDel{{Key: "k5"}}, eqSchema)
	eqBytesOlder := writeGenericParquet(t, []eqDel{{Key: "k7"}}, eqSchema)
	putBytes(t, store, "tbl/data/eq-del-seq2.parquet", eqBytesValid)
	putBytes(t, store, "tbl/data/eq-del-seq1.parquet", eqBytesOlder)

	metaRaw, _ := json.Marshal(map[string]any{
		"format-version":      3,
		"table-uuid":          "del-uuid",
		"location":            "s3://lake/tbl",
		"current-schema-id":   0,
		"current-snapshot-id": 10,
		"schemas": []map[string]any{{
			"schema-id": 0,
			"type":      "struct",
			"fields": []map[string]any{
				{"id": 1, "name": "id", "required": true, "type": "long"},
				{"id": 2, "name": "key", "required": true, "type": "string"},
				{"id": 3, "name": "payload", "required": false, "type": "string"},
			},
		}},
		"snapshots": []map[string]any{{
			"snapshot-id":     10,
			"sequence-number": 3,
			"schema-id":       0,
			"manifest-list":   "s3://lake/tbl/metadata/snap-10.avro",
		}},
	})
	snap, err := catalog.ParseTableMetadata(metaRaw, "s3://lake/tbl/metadata/v1.metadata.json", 10)
	if err != nil {
		t.Fatalf("ParseTableMetadata: %v", err)
	}

	task := catalog.FileScanTask{
		DataFilePath:   "s3://lake/tbl/data/d1.parquet",
		FileSizeBytes:  int64(len(dataBytes)),
		RecordCount:    8,
		SequenceNumber: 1,
		DeletionVector: &catalog.DeletionVectorRef{
			FilePath:           "s3://lake/tbl/data/dv.puffin",
			ContentOffset:      dvOffs[0][0],
			ContentSizeInBytes: dvOffs[0][1],
			Cardinality:        5,
			SequenceNumber:     3,
			ReferencedDataFile: "s3://lake/tbl/data/d1.parquet",
		},
		PosDeleteFiles: []catalog.DeleteFileRef{{
			FilePath:       "s3://lake/tbl/data/pos-del.parquet",
			SequenceNumber: 2,
			Content:        1,
		}},
		EqDeleteFiles: []catalog.DeleteFileRef{
			{FilePath: "s3://lake/tbl/data/eq-del-seq2.parquet", SequenceNumber: 2, Content: 2, EqualityIDs: []int32{2}},
			{FilePath: "s3://lake/tbl/data/eq-del-seq1.parquet", SequenceNumber: 1, Content: 2, EqualityIDs: []int32{2}},
		},
	}

	src, err := parquetscan.OpenIceberg(context.Background(), []catalog.FileScanTask{task}, snap, parquetscan.IcebergSourceOptions{
		Store:  store,
		Bucket: "lake",
	})
	if err != nil {
		t.Fatalf("OpenIceberg: %v", err)
	}
	defer func() { _ = src.Close() }()

	// 1. Full query: only rows 6 (id=7, key=k7) and 7 (id=8, key=k8) survive!
	res := runPPLOnSource(t, context.Background(), src, `source=t | fields id, key | sort id`)
	if res.Rows != 2 || res.Value(0, 0).Int != 7 || res.Value(1, 0).Int != 8 {
		t.Fatalf("expected surviving ids [7, 8], got rows=%d", res.Rows)
	}

	// 2. COUNT(*) must also exclude all deleted rows (both positional/DV AND equality deletes!).
	resCnt := runPPLOnSource(t, context.Background(), src, `source=t | stats count() as cnt`)
	if resCnt.Rows != 1 || resCnt.Value(0, 0).Int != 2 {
		t.Fatalf("expected count=2 after deletes, got %v", resCnt.Value(0, 0))
	}

	// 3. Query targeting ONLY deleted rows (id <= 5): must trigger 0 Stage 2 payload fetches!
	m := &parquetscan.ScanMetrics{}
	ctxM := parquetscan.WithMetrics(context.Background(), m)
	resDel := runPPLOnSource(t, ctxM, src, `source=t | where id <= 5 | fields id, payload`)
	if resDel.Rows != 0 {
		t.Fatalf("expected 0 surviving rows for id<=5, got %d", resDel.Rows)
	}
	if m.Stage2DataBytes.Load() != 0 {
		t.Fatalf("deleted rows MUST trigger 0 Stage 2 payload bytes, got %d", m.Stage2DataBytes.Load())
	}
}

func TestIcebergProviderDirectS3TimeTravel(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemStore()

	type row struct {
		ID  int64  `parquet:"id"`
		Env string `parquet:"env"`
	}
	pqSchema := parquet.NewSchema("root", parquet.Group{
		"id":  parquet.FieldID(parquet.Int(64), 1),
		"env": parquet.FieldID(parquet.String(), 2),
	})
	f1 := writeGenericParquet(t, []row{{ID: 1, Env: "prod"}, {ID: 2, Env: "prod"}}, pqSchema)
	f2 := writeGenericParquet(t, []row{{ID: 3, Env: "staging"}}, pqSchema)
	putBytes(t, store, "wh/logs/data/f1.parquet", f1)
	putBytes(t, store, "wh/logs/data/f2.parquet", f2)

	// Use IcebergProvider over a two-snapshot table to verify @snapshot=<id>.
	cfg := config.DefaultConfig().Ingest.Load
	cfg.AllowedS3Buckets = []string{"lake"}
	guard := load.NewDefaultPolicyGuard(cfg)

	// Build two snapshot manifest lists using real Avro OCF encoding via catalog.
	putIcebergTwoSnapshotTable(t, store, f1, f2)

	prov := parquetscan.NewIcebergProvider(parquetscan.IcebergProviderOptions{
		PolicyGuard: guard,
		S3Factory: func(_ context.Context, bucket, _, _ string, _ bool) (objstore.Store, error) {
			if bucket != "lake" {
				return nil, objstore.ErrAccessDenied
			}

			return nopCloseStore{store}, nil
		},
	})

	// Current snapshot (200) has 3 rows; time-travel @snapshot=100 has 2 rows.
	srcCur, err := prov.OpenTable(context.Background(), auth.KeyInfo{}, lake.ExternalTableSpec{
		Name:   "logs",
		URI:    "iceberg://lake/wh/logs",
		Format: lake.FormatIceberg,
	}, lake.RowFilter{})
	if err != nil {
		t.Fatalf("OpenTable current: %v", err)
	}
	resCur := runPPLOnSource(t, context.Background(), srcCur, `source=t | stats count() as cnt`)
	_ = srcCur.(interface{ Close() error }).Close()
	if resCur.Value(0, 0).Int != 3 {
		t.Fatalf("current snapshot count = %d, want 3", resCur.Value(0, 0).Int)
	}

	srcOld, err := prov.OpenTable(context.Background(), auth.KeyInfo{}, lake.ExternalTableSpec{
		Name:   "logs",
		URI:    "iceberg://lake/wh/logs@snapshot=100",
		Format: lake.FormatIceberg,
	}, lake.RowFilter{})
	if err != nil {
		t.Fatalf("OpenTable @snapshot=100: %v", err)
	}
	resOld := runPPLOnSource(t, context.Background(), srcOld, `source=t | stats count() as cnt`)
	_ = srcOld.(interface{ Close() error }).Close()
	if resOld.Value(0, 0).Int != 2 {
		t.Fatalf("@snapshot=100 count = %d, want 2", resOld.Value(0, 0).Int)
	}

	// Silence unused imports check if needed.
	_ = slices.Sort[[]int]
	_ = format.Int64
	_ = ir.OpEq
	_ = fmt.Sprint
}

func TestProvider_OpenTable_BareS3Prefix(t *testing.T) {
	store := objstore.NewMemStore()
	type row struct {
		ID int64 `parquet:"id"`
	}
	pqSchema := parquet.NewSchema("root", parquet.Group{
		"id": parquet.Int(64),
	})
	f1 := writeGenericParquet(t, []row{{ID: 1}, {ID: 2}}, pqSchema)
	putBytes(t, store, "flat/f.parquet", f1)
	putBytes(t, store, "flat/", nil) // 0-byte folder marker must be ignored
	putBytes(t, store, "flat/_SUCCESS", []byte("ok"))
	putBytes(t, store, "flat/_delta_log/00000.checkpoint.parquet", f1)
	putBytes(t, store, "flat/.hidden/extra.parquet", f1)

	cfg := config.DefaultConfig().Ingest.Load
	cfg.AllowedS3Buckets = []string{"ingestqa"}
	guard := load.NewDefaultPolicyGuard(cfg)

	prov := parquetscan.NewProvider(parquetscan.ProviderOptions{
		PolicyGuard: guard,
		S3Factory: func(_ context.Context, bucket, _, _ string, _ bool) (objstore.Store, error) {
			if bucket != "ingestqa" {
				return nil, objstore.ErrAccessDenied
			}
			return nopCloseStore{store}, nil
		},
	})

	for _, uri := range []string{
		"s3://ingestqa/flat/",
		"s3://ingestqa/flat",
		"s3://ingestqa/flat/*.parquet",
	} {
		t.Run(uri, func(t *testing.T) {
			src, err := prov.OpenTable(context.Background(), auth.KeyInfo{}, lake.ExternalTableSpec{
				Name:   "bare",
				URI:    uri,
				Format: lake.FormatParquet,
			}, lake.RowFilter{})
			if err != nil {
				t.Fatalf("OpenTable(%q): %v", uri, err)
			}
			defer src.(interface{ Close() error }).Close()
			res := runPPLOnSource(t, context.Background(), src, `source=t | stats count() as cnt`)
			if got := res.Value(0, 0).Int; got != 2 {
				t.Fatalf("OpenTable(%q) count = %d, want 2", uri, got)
			}
		})
	}
}

func putIcebergTwoSnapshotTable(t *testing.T, store *objstore.MemStore, f1, f2 []byte) {
	t.Helper()
	// Build minimal valid Avro OCF files inline (null codec, standard Avro header).
	writeOCF := func(schemaJSON string, records [][]byte) []byte {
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
	encStr := func(b []byte, s string) []byte {
		b = binary.AppendVarint(b, int64(len(s)))

		return append(b, s...)
	}

	mSchema := `{"type":"record","name":"manifest_entry","fields":[
		{"name":"status","type":"int"},
		{"name":"sequence_number","type":"long"},
		{"name":"data_file","type":{"type":"record","name":"r2","fields":[
			{"name":"content","type":"int"},
			{"name":"file_path","type":"string"},
			{"name":"file_format","type":"string"},
			{"name":"record_count","type":"long"},
			{"name":"file_size_in_bytes","type":"long"}
		]}}
	]}`
	encEntry := func(seq int64, path string, recs, sz int64) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1) // status=ADDED
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, 0) // content=DATA
		b = encStr(b, path)
		b = encStr(b, "PARQUET")
		b = binary.AppendVarint(b, recs)
		b = binary.AppendVarint(b, sz)

		return b
	}
	putBytes(t, store, "wh/logs/metadata/m1.avro", writeOCF(mSchema, [][]byte{
		encEntry(1, "s3://lake/wh/logs/data/f1.parquet", 2, int64(len(f1))),
	}))
	putBytes(t, store, "wh/logs/metadata/m2.avro", writeOCF(mSchema, [][]byte{
		encEntry(2, "s3://lake/wh/logs/data/f2.parquet", 1, int64(len(f2))),
	}))

	mlSchema := `{"type":"record","name":"manifest_file","fields":[
		{"name":"manifest_path","type":"string"},
		{"name":"content","type":"int"},
		{"name":"sequence_number","type":"long"}
	]}`
	encML := func(path string, seq int64) []byte {
		var b []byte
		b = encStr(b, path)
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, seq)

		return b
	}
	putBytes(t, store, "wh/logs/metadata/snap-100.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://lake/wh/logs/metadata/m1.avro", 1),
	}))
	putBytes(t, store, "wh/logs/metadata/snap-200.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://lake/wh/logs/metadata/m1.avro", 1),
		encML("s3://lake/wh/logs/metadata/m2.avro", 2),
	}))

	metaRaw, _ := json.Marshal(map[string]any{
		"format-version":      2,
		"table-uuid":          "tt-uuid",
		"location":            "s3://lake/wh/logs",
		"current-schema-id":   0,
		"current-snapshot-id": 200,
		"schemas": []map[string]any{{
			"schema-id": 0,
			"type":      "struct",
			"fields": []map[string]any{
				{"id": 1, "name": "id", "required": true, "type": "long"},
				{"id": 2, "name": "env", "required": false, "type": "string"},
			},
		}},
		"snapshots": []map[string]any{
			{"snapshot-id": 100, "sequence-number": 1, "schema-id": 0, "manifest-list": "s3://lake/wh/logs/metadata/snap-100.avro"},
			{"snapshot-id": 200, "sequence-number": 2, "schema-id": 0, "manifest-list": "s3://lake/wh/logs/metadata/snap-200.avro"},
		},
	})
	putBytes(t, store, "wh/logs/metadata/v2.metadata.json", metaRaw)
	putBytes(t, store, "wh/logs/metadata/version-hint.text", []byte("2\n"))
}

func buildCraftedDVPuffin(t *testing.T, refURI string, roaring64Bytes []byte, cardinality int64) ([]byte, int64, int64) {
	t.Helper()
	payload := make([]byte, 0, 4+len(roaring64Bytes))
	payload = append(payload, 0xD1, 0xD3, 0x39, 0x64)
	payload = append(payload, roaring64Bytes...)

	dvBlob := make([]byte, 0, 4+len(payload)+4)
	dvBlob = binary.BigEndian.AppendUint32(dvBlob, uint32(len(payload)))
	dvBlob = append(dvBlob, payload...)
	dvBlob = binary.BigEndian.AppendUint32(dvBlob, crc32.ChecksumIEEE(payload))

	var buf bytes.Buffer
	buf.WriteString("PFA1")
	off := int64(buf.Len())
	buf.Write(dvBlob)
	length := int64(len(dvBlob))

	footerJSON, err := json.Marshal(map[string]any{
		"blobs": []map[string]any{{
			"type":              catalog.PuffinDeletionVectorBlobType,
			"snapshot-id":       10,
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

func TestIcebergMultiRGUnsortedAndJavaCompatDeletionVectors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Write a 1,200-row Parquet file split across two 600-row RowGroups.
	type row struct {
		ID int64 `parquet:"id"`
	}
	pqSchema := parquet.NewSchema("root", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
	})
	var pqBuf bytes.Buffer
	pw := parquet.NewGenericWriter[row](&pqBuf, pqSchema)
	rows := make([]row, 1200)
	for i := range rows {
		rows[i] = row{ID: int64(i)}
	}
	if _, err := pw.Write(rows[:600]); err != nil {
		t.Fatal(err)
	}
	if err := pw.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := pw.Write(rows[600:]); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	dataBytes := pqBuf.Bytes()
	const dataURI = "s3://lake/tbl/data/multi-rg.parquet"

	metaRaw, _ := json.Marshal(map[string]any{
		"format-version":      3,
		"table-uuid":          "ghsa-dv-uuid",
		"location":            "s3://lake/tbl",
		"current-schema-id":   0,
		"current-snapshot-id": 10,
		"schemas": []map[string]any{{
			"schema-id": 0,
			"type":      "struct",
			"fields": []map[string]any{
				{"id": 1, "name": "id", "required": true, "type": "long"},
			},
		}},
		"snapshots": []map[string]any{{
			"snapshot-id":     10,
			"sequence-number": 2,
			"schema-id":       0,
			"manifest-list":   "s3://lake/tbl/metadata/snap-10.avro",
		}},
	})
	snap, err := catalog.ParseTableMetadata(metaRaw, "s3://lake/tbl/metadata/v1.metadata.json", 10)
	if err != nil {
		t.Fatal(err)
	}

	makeArray32 := func(vals ...uint16) []byte {
		var b []byte
		b = binary.LittleEndian.AppendUint32(b, 12346) // cookiePlain
		b = binary.LittleEndian.AppendUint32(b, 1)     // 1 container
		b = binary.LittleEndian.AppendUint16(b, 0)     // container key 0
		b = binary.LittleEndian.AppendUint16(b, uint16(len(vals)-1))
		b = binary.LittleEndian.AppendUint32(b, 16)
		for _, v := range vals {
			b = binary.LittleEndian.AppendUint16(b, v)
		}

		return b
	}
	makeEmpty32 := func() []byte {
		var b []byte
		b = binary.LittleEndian.AppendUint32(b, 12346)
		b = binary.LittleEndian.AppendUint32(b, 0)

		return b
	}
	makeRuns32 := func(card uint16, runs [][2]uint16) []byte {
		var b []byte
		b = binary.LittleEndian.AppendUint32(b, 12347)
		b = append(b, 0x01)
		b = binary.LittleEndian.AppendUint16(b, 0)
		b = binary.LittleEndian.AppendUint16(b, card-1)
		b = binary.LittleEndian.AppendUint16(b, uint16(len(runs)))
		for _, r := range runs {
			b = binary.LittleEndian.AppendUint16(b, r[0])
			b = binary.LittleEndian.AppendUint16(b, r[1])
		}

		return b
	}
	makeBitset32 := func(claimedCard uint16) []byte {
		var b []byte
		b = binary.LittleEndian.AppendUint32(b, 12346)
		b = binary.LittleEndian.AppendUint32(b, 1)
		b = binary.LittleEndian.AppendUint16(b, 0)
		b = binary.LittleEndian.AppendUint16(b, claimedCard-1)
		b = binary.LittleEndian.AppendUint32(b, 16)
		bits := make([]byte, 8192)
		bits[0] = 1

		return append(b, bits...)
	}

	type bucket struct {
		key  uint32
		part []byte
	}
	pack64 := func(bks ...bucket) []byte {
		var b []byte
		b = binary.LittleEndian.AppendUint64(b, uint64(len(bks)))
		for _, bk := range bks {
			b = binary.LittleEndian.AppendUint32(b, bk.key)
			b = append(b, bk.part...)
		}

		return b
	}

	runCountWorkers2 := func(store *objstore.MemStore, puffinBytes []byte, off, length, card int64) (int64, error) {
		putBytes(t, store, "tbl/data/multi-rg.parquet", dataBytes)
		putBytes(t, store, "tbl/data/dv.puffin", puffinBytes)
		task := catalog.FileScanTask{
			DataFilePath:   dataURI,
			FileSizeBytes:  int64(len(dataBytes)),
			RecordCount:    1200,
			SequenceNumber: 1,
			DeletionVector: &catalog.DeletionVectorRef{
				FilePath:               "s3://lake/tbl/data/dv.puffin",
				FileSizeBytes:          int64(len(puffinBytes)),
				ContentOffset:          off,
				ContentSizeInBytes:     length,
				Cardinality:            card,
				HasCardinality:         true,
				SequenceNumber:         2,
				ReferencedDataFile:     dataURI,
				DataFileRecordCount:    1200,
				HasDataFileRecordCount: true,
			},
		}
		src, err := parquetscan.OpenIceberg(ctx, []catalog.FileScanTask{task}, snap, parquetscan.IcebergSourceOptions{
			Store:  store,
			Bucket: "lake",
		})
		if err != nil {
			return 0, err
		}
		defer func() { _ = src.Close() }()

		comp, err := query.Compile(`source=t | stats count() as cnt`)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := irplan.Plan(comp.Plan, irplan.Options{Now: time.Now(), Ctx: ctx})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.RunExternal(ctx, src, plan, exec.Options{Workers: 2})
		if err != nil {
			return 0, err
		}

		return res.Value(0, 0).Int, nil
	}

	// 1. GHSA-5v4m-r9rh-pv5m reproducer: unsorted array container [700, 100, 800]
	// across 2x600-row RowGroups queried with Workers: 2 (`stats count()`), plus
	// unsorted 64-bit keys, unsorted/overlapping runs, and mismatched bitset popcount.
	for _, tc := range []struct {
		name  string
		bytes []byte
		card  int64
	}{
		{"unsorted_array_700_100_800", pack64(bucket{0, makeArray32(700, 100, 800)}), 3},
		{"unsorted_keys_1_0", pack64(bucket{1, makeArray32(1)}, bucket{0, makeArray32(1)}), 2},
		{"overlapping_runs", pack64(bucket{0, makeRuns32(10, [][2]uint16{{10, 5}, {12, 3}})}), 10},
		{"mismatched_bitset_popcount", pack64(bucket{0, makeBitset32(5000)}), 5000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := objstore.NewMemStore()
			pf, off, length := buildCraftedDVPuffin(t, dataURI, tc.bytes, tc.card)
			_, err := runCountWorkers2(store, pf, off, length, tc.card)
			if !errors.Is(err, catalog.ErrInvalidDeletionVector) {
				t.Fatalf("%s: got err=%v, want ErrInvalidDeletionVector", tc.name, err)
			}
		})
	}

	// 2. Empty 32-bit bucket (all-empty DV with cardinality 0) queried with Workers: 2 -> 1200 rows.
	t.Run("empty_32bit_bucket_card_0", func(t *testing.T) {
		store := objstore.NewMemStore()
		pf, off, length := buildCraftedDVPuffin(t, dataURI, pack64(bucket{0, makeEmpty32()}), 0)
		cnt, err := runCountWorkers2(store, pf, off, length, 0)
		if err != nil || cnt != 1200 {
			t.Fatalf("empty 32-bit bucket count=%d err=%v, want 1200 nil", cnt, err)
		}
	})

	// 3. Java Iceberg empty bucket key=0 + valid bucket key=1 validated against 1,200-row DataFileRecordCount.
	t.Run("java_empty_key0_high_key1_bounds_check", func(t *testing.T) {
		store := objstore.NewMemStore()
		pf, off, length := buildCraftedDVPuffin(t, dataURI, pack64(
			bucket{0, makeEmpty32()},
			bucket{1, makeArray32(5)},
		), 1)
		_, err := runCountWorkers2(store, pf, off, length, 1)
		if !errors.Is(err, catalog.ErrInvalidDeletionVector) {
			t.Fatalf("expected ErrInvalidDeletionVector for key=1 position >= 1200, got %v", err)
		}
	})
}

func TestIcebergMetadataOnlyCountAndExternalDeleteBitmap(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	type row struct {
		ID int64 `parquet:"id"`
	}
	pqSchema := parquet.NewSchema("root", parquet.Group{
		"id": parquet.FieldID(parquet.Int(64), 1),
	})

	// RG 0 has 140,000 rows (> 2 * MaxBatchRows = 131,072 -> 3 batches:
	// [0, 65536), [65536, 131072), [131072, 140000)); RG 1 has 5,000 rows.
	const rg0Rows = 140_000
	const rg1Rows = 5_000
	const totalRows = rg0Rows + rg1Rows

	var pqBuf bytes.Buffer
	pw := parquet.NewGenericWriter[row](&pqBuf, pqSchema)
	allRows := make([]row, totalRows)
	for i := range allRows {
		allRows[i] = row{ID: int64(i)}
	}
	if _, err := pw.Write(allRows[:rg0Rows]); err != nil {
		t.Fatal(err)
	}
	if err := pw.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := pw.Write(allRows[rg0Rows:]); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	dataBytes := pqBuf.Bytes()
	const dataURI = "s3://lake/tbl/data/count-fast.parquet"

	metaRaw, _ := json.Marshal(map[string]any{
		"format-version":      3,
		"table-uuid":          "count-fast-uuid",
		"location":            "s3://lake/tbl",
		"current-schema-id":   0,
		"current-snapshot-id": 10,
		"schemas": []map[string]any{{
			"schema-id": 0,
			"type":      "struct",
			"fields": []map[string]any{
				{"id": 1, "name": "id", "required": true, "type": "long"},
			},
		}},
		"snapshots": []map[string]any{{
			"snapshot-id":     10,
			"sequence-number": 2,
			"schema-id":       0,
			"manifest-list":   "s3://lake/tbl/metadata/snap-10.avro",
		}},
	})
	snap, err := catalog.ParseTableMetadata(metaRaw, "s3://lake/tbl/metadata/v1.metadata.json", 10)
	if err != nil {
		t.Fatal(err)
	}

	openWithDV := func(t *testing.T, bm *goaring64.Bitmap) *parquetscan.Source {
		t.Helper()
		store := objstore.NewMemStore()
		putBytes(t, store, "tbl/data/count-fast.parquet", dataBytes)
		task := catalog.FileScanTask{
			DataFilePath:   dataURI,
			FileSizeBytes:  int64(len(dataBytes)),
			RecordCount:    totalRows,
			SequenceNumber: 1,
		}
		if bm != nil {
			pf, offs, err := catalog.EncodePuffinDeletionVectors([]catalog.PuffinDeletionVectorEntry{
				{ReferencedDataFile: dataURI, SnapshotID: 10, SequenceNumber: 2, Bitmap: bm},
			})
			if err != nil {
				t.Fatal(err)
			}
			putBytes(t, store, "tbl/data/dv.puffin", pf)
			task.DeletionVector = &catalog.DeletionVectorRef{
				FilePath:               "s3://lake/tbl/data/dv.puffin",
				FileSizeBytes:          int64(len(pf)),
				ContentOffset:          offs[0][0],
				ContentSizeInBytes:     offs[0][1],
				Cardinality:            int64(bm.Count()),
				HasCardinality:         true,
				SequenceNumber:         2,
				ReferencedDataFile:     dataURI,
				DataFileRecordCount:    totalRows,
				HasDataFileRecordCount: true,
			}
		}
		src, err := parquetscan.OpenIceberg(ctx, []catalog.FileScanTask{task}, snap, parquetscan.IcebergSourceOptions{
			Store:  store,
			Bucket: "lake",
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = src.Close() })

		return src
	}

	// 1. 0% deleted (both nil DV and empty 0-cardinality DV).
	for _, tc := range []struct {
		name string
		bm   *goaring64.Bitmap
	}{
		{"nil_dv", nil},
		{"empty_dv", new(goaring64.Bitmap)},
	} {
		t.Run("zero_deleted/"+tc.name, func(t *testing.T) {
			src := openWithDV(t, tc.bm)
			m := &parquetscan.ScanMetrics{}
			res := runPPLOnSource(t, parquetscan.WithMetrics(ctx, m), src, `source=t | stats count() as cnt`)
			if got := res.Value(0, 0).Int; got != totalRows {
				t.Fatalf("got count=%d, want %d", got, totalRows)
			}
			if m.Stage1DataBytes.Load() != 0 || m.Stage2DataBytes.Load() != 0 || m.PagesDecoded.Load() != 0 {
				t.Fatalf("expected 0 data bytes/pages decoded on metadata COUNT(*), got s1=%d s2=%d pages=%d",
					m.Stage1DataBytes.Load(), m.Stage2DataBytes.Load(), m.PagesDecoded.Load())
			}
		})
	}

	// 2. Partial deletes spanning all 3 MaxBatchRows batches of RG 0 and RG 1
	// (> 600 deleted positions to also exercise multi-batch Cursor.Fill on projected queries).
	t.Run("partial_deletes_multi_batch", func(t *testing.T) {
		var bd goaring64.Builder
		var deletedSum int64
		addDel := func(p uint64) {
			if bd.Add(p) {
				deletedSum += int64(p)
			}
		}
		// Boundary positions around MaxBatchRows (65536, 131072) and RG boundary (140000).
		for _, p := range []uint64{0, 1, 63, 64, 65535, 65536, 65537, 131071, 131072, 139999, 140000, 144999} {
			addDel(p)
		}
		for p := uint64(10); p < totalRows; p += 211 {
			addDel(p)
		}
		bm := bd.Bitmap(nil)
		wantCount := int64(totalRows) - int64(bm.Count())
		wantSum := int64(totalRows)*int64(totalRows-1)/2 - deletedSum

		src := openWithDV(t, bm)
		m := &parquetscan.ScanMetrics{}
		resCnt := runPPLOnSource(t, parquetscan.WithMetrics(ctx, m), src, `source=t | stats count() as cnt`)
		if got := resCnt.Value(0, 0).Int; got != wantCount {
			t.Fatalf("metadata count=%d, want %d", got, wantCount)
		}
		if m.PagesDecoded.Load() != 0 {
			t.Fatalf("expected 0 pages decoded on metadata COUNT(*), got %d", m.PagesDecoded.Load())
		}

		// Also verify projected/aggregated path (Cursor.Fill into delBitsBuf across >600 deletes).
		resSum := runPPLOnSource(t, ctx, src, `source=t | stats count() as cnt, sum(id) as s`)
		if gotCnt, gotSum := resSum.Value(0, 0).Int, resSum.Value(0, 1).Int; gotCnt != wantCount || gotSum != wantSum {
			t.Fatalf("projected count/sum=(%d, %d), want (%d, %d)", gotCnt, gotSum, wantCount, wantSum)
		}
	})

	// 3. 100%-deleted RowGroup skipped early (RG 1 100% deleted, plus 100% of entire file deleted).
	t.Run("full_row_group_deleted_early_skip", func(t *testing.T) {
		var bd goaring64.Builder
		bd.Add(5)
		bd.Add(70_000)
		bd.AddSpan(rg0Rows, totalRows-1) // 100% of RG 1 deleted!
		bm := bd.Bitmap(nil)

		src := openWithDV(t, bm)
		m := &parquetscan.ScanMetrics{}
		res := runPPLOnSource(t, parquetscan.WithMetrics(ctx, m), src, `source=t | stats count() as cnt`)
		want := int64(rg0Rows - 2)
		if got := res.Value(0, 0).Int; got != want {
			t.Fatalf("count=%d, want %d", got, want)
		}
		if m.PagesDecoded.Load() != 0 {
			t.Fatalf("expected 0 pages decoded, got %d", m.PagesDecoded.Load())
		}

		// 100% of both RowGroups deleted -> returns 0 with 0 pages decoded.
		srcAll := openWithDV(t, goaring64.FromSpan(0, totalRows-1))
		resAll := runPPLOnSource(t, ctx, srcAll, `source=t | stats count() as cnt`)
		if got := resAll.Value(0, 0).Int; got != 0 {
			t.Fatalf("all-deleted count=%d, want 0", got)
		}
	})

	// 4. External lake.DeleteBitmap word-level popcount across non-64-aligned [start, end)
	// page intervals in emitMetadataOnlyRowGroup.
	t.Run("external_delete_bitmap_unaligned_intervals", func(t *testing.T) {
		type tsRow struct {
			TS  int64  `parquet:"ts,timestamp(nanosecond)"`
			Pad string `parquet:"pad"`
		}
		// Write small pages (~15-20 rows per page) where two middle bands of rows have TS < 0
		// so Level 2a time page pruning (MinTime: 0) creates multiple non-64-aligned [start, end) intervals!
		const nRows = 613 // deliberately non-64-aligned total rows
		smallRows := make([]tsRow, nRows)
		pad := "0123456789abcdef0123456789abcdef"
		for i := range smallRows {
			ts := int64(1_000_000 + i)
			if (i >= 70 && i < 190) || (i >= 340 && i < 460) {
				ts = -1_000_000
			}
			smallRows[i] = tsRow{TS: ts, Pad: pad}
		}
		var sBuf bytes.Buffer
		sw := parquet.NewGenericWriter[tsRow](&sBuf, parquet.PageBufferSize(128))
		if _, err := sw.Write(smallRows); err != nil {
			t.Fatal(err)
		}
		if err := sw.Close(); err != nil {
			t.Fatal(err)
		}

		store := objstore.NewMemStore()
		meta, err := store.Put(ctx, "unaligned.parquet", bytes.NewReader(sBuf.Bytes()), objstore.PutOptions{
			ContentLength: int64(sBuf.Len()),
		})
		if err != nil {
			t.Fatal(err)
		}

		var delPositions []int
		delSet := make(map[int]bool)
		for _, p := range []int{0, 1, 17, 63, 64, 65, 70, 127, 128, 189, 190, 255, 256, 339, 340, 459, 460, 511, 512, 611, 612} {
			delPositions = append(delPositions, p)
			delSet[p] = true
		}
		for p := 3; p < nRows; p += 11 {
			if !delSet[p] {
				delPositions = append(delPositions, p)
				delSet[p] = true
			}
		}

		extDel := staticDeleteBitmap{deleted: map[int][]int{0: delPositions}}

		src, err := parquetscan.OpenStore(ctx, store, "bkt", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{
			Filter: lake.RowFilter{Deletes: extDel},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = src.Close() }()

		// Unfiltered metadata-only COUNT(*) over non-64-aligned 613-row RG with external DeleteBitmap.
		var gotUnfiltered int
		if err := src.Scan(ctx, exec.ExternalScanReq{Workers: 1}, func(_ int, b *exec.ExternalBatch) error {
			gotUnfiltered += b.Rows

			return nil
		}); err != nil {
			t.Fatal(err)
		}
		wantUnfiltered := nRows - len(delSet)
		if gotUnfiltered != wantUnfiltered {
			t.Fatalf("unfiltered external DeleteBitmap count=%d, want %d", gotUnfiltered, wantUnfiltered)
		}

		// Level 2a time-pruned non-64-aligned page intervals in emitMetadataOnlyRowGroup!
		m := &parquetscan.ScanMetrics{}
		var gotMetaIntervals int
		if err := src.Scan(parquetscan.WithMetrics(ctx, m), exec.ExternalScanReq{
			MinTime:    0,
			HasMinTime: true,
			Workers:    1,
		}, func(_ int, b *exec.ExternalBatch) error {
			gotMetaIntervals += b.Rows

			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if m.PagesSkipped.Load() == 0 {
			t.Fatalf("expected Level 2a page pruning to skip negative-TS pages and create split intervals")
		}

		// Compare against exact materialized _time filter scan over the identical DeleteBitmap.
		var wantFiltered int
		if err := src.Scan(ctx, exec.ExternalScanReq{
			Paths:      []string{"_time"},
			MinTime:    0,
			HasMinTime: true,
			Workers:    1,
		}, func(_ int, b *exec.ExternalBatch) error {
			for _, ts := range b.Times[:b.Rows] {
				if ts >= 0 {
					wantFiltered++
				}
			}

			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if gotMetaIntervals < wantFiltered || gotMetaIntervals >= gotUnfiltered {
			t.Fatalf("pruned interval count=%d out of expected [%d..%d)", gotMetaIntervals, wantFiltered, gotUnfiltered)
		}
	})
}
