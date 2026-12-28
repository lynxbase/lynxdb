package rest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/config"
	lakecatalog "github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type nopCloseMemStore struct{ objstore.Store }

func (nopCloseMemStore) Close() error { return nil }

type icebergTestRT func(*http.Request) (*http.Response, error)

func (f icebergTestRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestIcebergDirectS3AndRESTCatalogExternalTables(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "db")

	// Build a two-snapshot Iceberg v2 table in MemStore.
	type logRow struct {
		Service string `parquet:"service"`
		Status  int64  `parquet:"status"`
	}
	pqSchema := parquet.NewSchema("root", parquet.Group{
		"service": parquet.FieldID(parquet.String(), 1),
		"status":  parquet.FieldID(parquet.Int(64), 2),
	})
	writePQ := func(rows []logRow) []byte {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[logRow](&buf, pqSchema)
		if _, err := w.Write(rows); err != nil {
			t.Fatalf("write parquet: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close parquet: %v", err)
		}

		return buf.Bytes()
	}
	f1 := writePQ([]logRow{{Service: "auth", Status: 200}, {Service: "billing", Status: 500}})
	f2 := writePQ([]logRow{{Service: "auth", Status: 503}})

	memStore := objstore.NewMemStore()
	put := func(key string, data []byte) {
		if _, err := memStore.Put(context.Background(), key, bytes.NewReader(data), objstore.PutOptions{ContentLength: int64(len(data))}); err != nil {
			t.Fatalf("put %q: %v", key, err)
		}
	}
	put("warehouse/otel/logs/data/f1.parquet", f1)
	put("warehouse/otel/logs/data/f2.parquet", f2)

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
	encEntry := func(seq int64, p string, recs, sz int64) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, 0)
		b = encStr(b, p)
		b = encStr(b, "PARQUET")
		b = binary.AppendVarint(b, recs)
		b = binary.AppendVarint(b, sz)

		return b
	}
	put("warehouse/otel/logs/metadata/m1.avro", writeOCF(mSchema, [][]byte{
		encEntry(1, "s3://test-bucket/warehouse/otel/logs/data/f1.parquet", 2, int64(len(f1))),
	}))
	put("warehouse/otel/logs/metadata/m2.avro", writeOCF(mSchema, [][]byte{
		encEntry(2, "s3://test-bucket/warehouse/otel/logs/data/f2.parquet", 1, int64(len(f2))),
	}))

	mlSchema := `{"type":"record","name":"manifest_file","fields":[
		{"name":"manifest_path","type":"string"},
		{"name":"content","type":"int"},
		{"name":"sequence_number","type":"long"}
	]}`
	encML := func(p string, seq int64) []byte {
		var b []byte
		b = encStr(b, p)
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, seq)

		return b
	}
	put("warehouse/otel/logs/metadata/snap-100.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://test-bucket/warehouse/otel/logs/metadata/m1.avro", 1),
	}))
	put("warehouse/otel/logs/metadata/snap-200.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://test-bucket/warehouse/otel/logs/metadata/m1.avro", 1),
		encML("s3://test-bucket/warehouse/otel/logs/metadata/m2.avro", 2),
	}))

	metaDoc := map[string]any{
		"format-version":      2,
		"table-uuid":          "rest-e2e-uuid",
		"location":            "s3://test-bucket/warehouse/otel/logs",
		"current-schema-id":   0,
		"current-snapshot-id": 200,
		"schemas": []map[string]any{{
			"schema-id": 0,
			"type":      "struct",
			"fields": []map[string]any{
				{"id": 1, "name": "service", "required": true, "type": "string"},
				{"id": 2, "name": "status", "required": true, "type": "long"},
			},
		}},
		"snapshots": []map[string]any{
			{"snapshot-id": 100, "sequence-number": 1, "schema-id": 0, "manifest-list": "s3://test-bucket/warehouse/otel/logs/metadata/snap-100.avro"},
			{"snapshot-id": 200, "sequence-number": 2, "schema-id": 0, "manifest-list": "s3://test-bucket/warehouse/otel/logs/metadata/snap-200.avro"},
		},
	}
	metaRaw, _ := json.Marshal(metaDoc)
	put("warehouse/otel/logs/metadata/v2.metadata.json", metaRaw)
	put("warehouse/otel/logs/metadata/version-hint.text", []byte("2\n"))

	// In-process mock Iceberg REST Catalog HTTP client.
	restHTTP := &http.Client{
		Transport: icebergTestRT(func(r *http.Request) (*http.Response, error) {
			respond := func(code int, body any) *http.Response {
				b, _ := json.Marshal(body)

				return &http.Response{
					StatusCode: code,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(bytes.NewReader(b)),
				}
			}
			switch r.URL.Path {
			case "/v1/config":
				return respond(http.StatusOK, map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}}), nil
			case "/v1/namespaces/otel/tables/logs":
				return respond(http.StatusOK, map[string]any{
					"metadata-location": "s3://test-bucket/warehouse/otel/logs/metadata/v2.metadata.json",
					"metadata":          metaDoc,
				}), nil
			default:
				return respond(http.StatusNotFound, map[string]string{"path": r.URL.Path}), nil
			}
		}),
	}

	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.Load.AllowedS3Buckets = []string{"test-bucket"}
	ingestCfg.Load.AllowedHTTPPrefixes = []string{"http://catalog.internal:8181"}

	srv, err := NewServerWithOptions(Config{
		DataDir: dataDir,
		Ingest:  ingestCfg,
	},
		WithLoadS3Factory(func(_ context.Context, bucket, _, _ string, _ bool) (objstore.Store, error) {
			if bucket != "test-bucket" {
				return nil, objstore.ErrAccessDenied
			}

			return nopCloseMemStore{memStore}, nil
		}),
		WithIcebergHTTPClient(restHTTP),
	)
	if err != nil {
		t.Fatalf("NewServerWithOptions: %v", err)
	}
	t.Cleanup(func() { srv.closeDB() })

	doReq := func(method, target string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, bytes.NewReader(body))
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)

		return rec
	}

	runPPLCount := func(q string) float64 {
		t.Helper()
		b, _ := json.Marshal(map[string]string{"query": q})
		rec := doReq(http.MethodPost, "/api/v1/query", b)
		if rec.Code != http.StatusOK {
			t.Fatalf("query %q status=%d body=%s", q, rec.Code, rec.Body.String())
		}
		var out struct {
			Data struct {
				Rows [][]any `json:"rows"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || len(out.Data.Rows) != 1 {
			t.Fatalf("unexpected query output for %q: %s", q, rec.Body.String())
		}

		return out.Data.Rows[0][0].(float64)
	}

	// 1. Ad-hoc direct-S3 Iceberg query & time travel.
	if got := runPPLCount(`source="iceberg://test-bucket/warehouse/otel/logs" | stats count()`); got != 3 {
		t.Fatalf("direct iceberg current count = %v, want 3", got)
	}
	if got := runPPLCount(`source="iceberg://test-bucket/warehouse/otel/logs@snapshot=100" | stats count()`); got != 2 {
		t.Fatalf("direct iceberg @snapshot=100 count = %v, want 2", got)
	}

	// 2. Ad-hoc Iceberg REST Catalog query & time travel.
	if got := runPPLCount(`source="iceberg:rest://catalog.internal:8181/otel.logs" | stats count()`); got != 3 {
		t.Fatalf("rest iceberg current count = %v, want 3", got)
	}
	if got := runPPLCount(`source="iceberg:rest://catalog.internal:8181/otel.logs@snapshot=100" | stats count()`); got != 2 {
		t.Fatalf("rest iceberg @snapshot=100 count = %v, want 2", got)
	}

	// 3. Register Iceberg external table (format inferred from iceberg:rest://) and query with @snapshot=.
	rec := doReq(http.MethodPost, "/api/v1/tables/external", []byte(`{"name":"otel_iceberg","uri":"iceberg:rest://catalog.internal:8181/otel.logs"}`))
	if rec.Code != http.StatusCreated {
		t.Fatalf("register iceberg REST table status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := runPPLCount(`source=otel_iceberg | stats count()`); got != 3 {
		t.Fatalf("registered iceberg count = %v, want 3", got)
	}
	if got := runPPLCount(`source="otel_iceberg@snapshot=100" | stats count()`); got != 2 {
		t.Fatalf("registered iceberg @snapshot=100 count = %v, want 2", got)
	}

	// 4. PolicyGuard rejections (403 Forbidden) & unknown snapshot (404 Not Found).
	deniedS3, _ := json.Marshal(map[string]string{"query": `source="iceberg://denied-bucket/wh/t" | stats count()`})
	if r := doReq(http.MethodPost, "/api/v1/query", deniedS3); r.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for denied iceberg bucket, got %d: %s", r.Code, r.Body.String())
	}
	deniedREST := []byte(`{"name":"bad_rest","uri":"iceberg:rest://evil.example.com:8181/ns.tbl"}`)
	if r := doReq(http.MethodPost, "/api/v1/tables/external", deniedREST); r.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for denied REST catalog host, got %d: %s", r.Code, r.Body.String())
	}
	missingSnap, _ := json.Marshal(map[string]string{"query": `source="iceberg://test-bucket/warehouse/otel/logs@snapshot=999999" | stats count()`})
	if r := doReq(http.MethodPost, "/api/v1/query", missingSnap); r.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown snapshot, got %d: %s", r.Code, r.Body.String())
	}
}

func TestIcebergEqualityDeletesPartitionScopingRESTAndDirect(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "db")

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

	memStore := objstore.NewMemStore()
	put := func(key string, data []byte) {
		if _, err := memStore.Put(context.Background(), key, bytes.NewReader(data), objstore.PutOptions{ContentLength: int64(len(data))}); err != nil {
			t.Fatalf("put %q: %v", key, err)
		}
	}
	put("tbl/data/a.parquet", aBytes)
	put("tbl/data/b.parquet", bBytes)
	put("tbl/data/equality-a.parquet", eqBytes)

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
			{"name":"partition","type":{"type":"record","name":"r102","fields":[
				{"name":"p","type":"string"}
			]}},
			{"name":"record_count","type":"long"},
			{"name":"file_size_in_bytes","type":"long"},
			{"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
		]}}
	]}`
	encEntry := func(seq, content int64, p, partVal string, recs, sz int64, eqIDs []int32) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, content)
		b = encStr(b, p)
		b = encStr(b, "PARQUET")
		b = encStr(b, partVal)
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
	mData := writeOCF(mSchema, [][]byte{
		encEntry(1, 0, "s3://eq-lake/tbl/data/a.parquet", "a", 2, int64(len(aBytes)), nil),
		encEntry(1, 0, "s3://eq-lake/tbl/data/b.parquet", "b", 2, int64(len(bBytes)), nil),
	})
	mDel := writeOCF(mSchema, [][]byte{
		encEntry(2, 2, "s3://eq-lake/tbl/data/equality-a.parquet", "a", 1, int64(len(eqBytes)), []int32{1}),
	})
	put("tbl/metadata/m-data.avro", mData)
	put("tbl/metadata/m-deletes.avro", mDel)

	mlSchema := `{"type":"record","name":"manifest_file","fields":[
		{"name":"manifest_path","type":"string"},
		{"name":"manifest_length","type":"long"},
		{"name":"partition_spec_id","type":"int"},
		{"name":"content","type":"int"},
		{"name":"sequence_number","type":"long"}
	]}`
	encML := func(p string, length, specID, content, seq int64) []byte {
		var b []byte
		b = encStr(b, p)
		b = binary.AppendVarint(b, length)
		b = binary.AppendVarint(b, specID)
		b = binary.AppendVarint(b, content)
		b = binary.AppendVarint(b, seq)

		return b
	}
	put("tbl/metadata/snap-100.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://eq-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 0, 1),
	}))
	put("tbl/metadata/snap-200.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://eq-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 0, 1),
		encML("s3://eq-lake/tbl/metadata/m-deletes.avro", int64(len(mDel)), 0, 1, 2),
	}))

	metaDoc := map[string]any{
		"format-version":      2,
		"table-uuid":          "rest-eq-part-uuid",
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
	}
	metaRaw, _ := json.Marshal(metaDoc)
	put("tbl/metadata/v1.metadata.json", metaRaw)
	put("tbl/metadata/version-hint.text", []byte("1\n"))

	restHTTP := &http.Client{
		Transport: icebergTestRT(func(r *http.Request) (*http.Response, error) {
			respond := func(code int, body any) *http.Response {
				b, _ := json.Marshal(body)

				return &http.Response{
					StatusCode: code,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(bytes.NewReader(b)),
				}
			}
			switch r.URL.Path {
			case "/v1/config":
				return respond(http.StatusOK, map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}}), nil
			case "/v1/namespaces/ns/tables/eqpart":
				return respond(http.StatusOK, map[string]any{
					"metadata-location": "s3://eq-lake/tbl/metadata/v1.metadata.json",
					"metadata":          metaDoc,
				}), nil
			default:
				return respond(http.StatusNotFound, map[string]string{"path": r.URL.Path}), nil
			}
		}),
	}

	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.Load.AllowedS3Buckets = []string{"eq-lake"}
	ingestCfg.Load.AllowedHTTPPrefixes = []string{"http://catalog.internal:8181"}

	srv, err := NewServerWithOptions(Config{DataDir: dataDir, Ingest: ingestCfg},
		WithLoadS3Factory(func(_ context.Context, bucket, _, _ string, _ bool) (objstore.Store, error) {
			if bucket != "eq-lake" {
				return nil, objstore.ErrAccessDenied
			}

			return nopCloseMemStore{memStore}, nil
		}),
		WithIcebergHTTPClient(restHTTP),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.closeDB() })

	doReq := func(method, target string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, bytes.NewReader(body))
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)

		return rec
	}

	rec := doReq(http.MethodPost, "/api/v1/tables/external", []byte(`{"name":"eq_rest","uri":"iceberg:rest://catalog.internal:8181/ns.eqpart"}`))
	if rec.Code != http.StatusCreated {
		t.Fatalf("register external table status=%d body=%s", rec.Code, rec.Body.String())
	}

	assertRows := func(endpoint string, payload map[string]string, want [][]any) {
		t.Helper()
		b, _ := json.Marshal(payload)
		r := doReq(http.MethodPost, endpoint, b)
		if r.Code != http.StatusOK {
			t.Fatalf("%s %v status=%d body=%s", endpoint, payload, r.Code, r.Body.String())
		}
		var out struct {
			Data struct {
				Events []map[string]any `json:"events"`
			} `json:"data"`
		}
		if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode response: %v (%s)", err, r.Body.String())
		}
		if len(out.Data.Events) != len(want) {
			t.Fatalf("%v: got events %v, want %v", payload, out.Data.Events, want)
		}
		for i := range want {
			ev := out.Data.Events[i]
			if ev["id"] != want[i][0] || ev["p"] != want[i][1] {
				t.Fatalf("%v event %d: got %v, want [id=%v p=%v] (full: %v)", payload, i, ev, want[i][0], want[i][1], out.Data.Events)
			}
		}
	}

	wantSnap200 := [][]any{{float64(8), "a"}, {float64(7), "b"}, {float64(8), "b"}}
	wantSnap100 := [][]any{{float64(7), "a"}, {float64(8), "a"}, {float64(7), "b"}, {float64(8), "b"}}

	// REST external table: PPL and SQL, current snapshot 200 and older snapshot 100.
	assertRows("/api/v1/query", map[string]string{"query": `source=eq_rest | fields id, p | sort p, id`}, wantSnap200)
	assertRows("/api/v1/query", map[string]string{"query": `source="eq_rest@snapshot=100" | fields id, p | sort p, id`}, wantSnap100)
	assertRows("/api/v1/query", map[string]string{"lang": "sql", "query": `SELECT id, p FROM eq_rest ORDER BY p, id`}, wantSnap200)
	assertRows("/api/v1/query", map[string]string{"lang": "sql", "query": `SELECT id, p FROM "eq_rest@snapshot=100" ORDER BY p, id`}, wantSnap100)

	// Direct-S3 ad-hoc Iceberg path: PPL and SQL.
	assertRows("/api/v1/query", map[string]string{"query": `source="iceberg://eq-lake/tbl" | fields id, p | sort p, id`}, wantSnap200)
	assertRows("/api/v1/query", map[string]string{"query": `source="iceberg://eq-lake/tbl@snapshot=100" | fields id, p | sort p, id`}, wantSnap100)
	assertRows("/api/v1/query", map[string]string{"lang": "sql", "query": `SELECT id, p FROM "iceberg://eq-lake/tbl" ORDER BY p, id`}, wantSnap200)
}

func TestIcebergV3DeletionVectorsAndFormatVersionRESTAndDirect(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "db")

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

	aBytes := writeIDs(0, 1200)
	bBytes := writeIDs(1200, 1200)

	bmA, bmB := roaring64.New(), roaring64.New()
	bmA.AddMany([]uint64{0, 1, 599, 600, 1199})
	bmB.AddMany([]uint64{0, 2, 600, 701, 1199})
	puffinBytes, offs, err := lakecatalog.EncodePuffinDeletionVectors([]lakecatalog.PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://dv-lake/tbl/data/a.parquet", SnapshotID: 200, SequenceNumber: 2, Bitmap: bmA},
		{ReferencedDataFile: "s3://dv-lake/tbl/data/b.parquet", SnapshotID: 200, SequenceNumber: 2, Bitmap: bmB},
	})
	if err != nil {
		t.Fatal(err)
	}

	memStore := objstore.NewMemStore()
	put := func(key string, data []byte) {
		if _, err := memStore.Put(context.Background(), key, bytes.NewReader(data), objstore.PutOptions{ContentLength: int64(len(data))}); err != nil {
			t.Fatalf("put %q: %v", key, err)
		}
	}
	put("tbl/data/a.parquet", aBytes)
	put("tbl/data/b.parquet", bBytes)
	put("tbl/data/packed.puffin", puffinBytes)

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
			{"name":"file_size_in_bytes","type":"long"},
			{"name":"referenced_data_file","type":["null","string"]},
			{"name":"content_offset","type":["null","long"]},
			{"name":"content_size_in_bytes","type":["null","long"]}
		]}}
	]}`
	encData := func(seq int64, p string, recs, sz int64) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, 0)
		b = encStr(b, p)
		b = encStr(b, "PARQUET")
		b = binary.AppendVarint(b, recs)
		b = binary.AppendVarint(b, sz)
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, 0)
		b = binary.AppendVarint(b, 0)

		return b
	}
	encDV := func(seq int64, p, ref string, card, sz, off, length int64) []byte {
		var b []byte
		b = binary.AppendVarint(b, 1)
		b = binary.AppendVarint(b, seq)
		b = binary.AppendVarint(b, 1)
		b = encStr(b, p)
		b = encStr(b, "PUFFIN")
		b = binary.AppendVarint(b, card)
		b = binary.AppendVarint(b, sz)
		b = binary.AppendVarint(b, 1)
		b = encStr(b, ref)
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
	encML := func(p string, length, specID, content, seq int64) []byte {
		var b []byte
		b = encStr(b, p)
		b = binary.AppendVarint(b, length)
		b = binary.AppendVarint(b, specID)
		b = binary.AppendVarint(b, content)
		b = binary.AppendVarint(b, seq)

		return b
	}

	mData := writeOCF(mSchema, [][]byte{
		encData(1, "s3://dv-lake/tbl/data/a.parquet", 1200, int64(len(aBytes))),
		encData(1, "s3://dv-lake/tbl/data/b.parquet", 1200, int64(len(bBytes))),
	})
	mDelValid := writeOCF(mSchema, [][]byte{
		encDV(2, "s3://dv-lake/tbl/data/packed.puffin", "s3://dv-lake/tbl/data/a.parquet", 5, int64(len(puffinBytes)), offs[0][0], offs[0][1]),
		encDV(2, "s3://dv-lake/tbl/data/packed.puffin", "s3://dv-lake/tbl/data/b.parquet", 5, int64(len(puffinBytes)), offs[1][0], offs[1][1]),
	})
	mDelWrongTarget := writeOCF(mSchema, [][]byte{
		encDV(2, "s3://dv-lake/tbl/data/packed.puffin", "s3://dv-lake/tbl/data/a.parquet", 5, int64(len(puffinBytes)), offs[1][0], offs[1][1]),
		encDV(2, "s3://dv-lake/tbl/data/packed.puffin", "s3://dv-lake/tbl/data/b.parquet", 5, int64(len(puffinBytes)), offs[1][0], offs[1][1]),
	})
	put("tbl/metadata/m-data.avro", mData)
	put("tbl/metadata/m-del.avro", mDelValid)
	put("tbl/metadata/m-del-bad.avro", mDelWrongTarget)

	put("tbl/metadata/snap-100.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://dv-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 0, 1),
	}))
	put("tbl/metadata/snap-200.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://dv-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 0, 1),
		encML("s3://dv-lake/tbl/metadata/m-del.avro", int64(len(mDelValid)), 0, 1, 2),
	}))
	put("tbl/metadata/snap-bad.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://dv-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 0, 1),
		encML("s3://dv-lake/tbl/metadata/m-del-bad.avro", int64(len(mDelWrongTarget)), 0, 1, 2),
	}))
	put("tbl/metadata/snap-bad-spec.avro", writeOCF(mlSchema, [][]byte{
		encML("s3://dv-lake/tbl/metadata/m-data.avro", int64(len(mData)), 0, 0, 1),
		encML("s3://dv-lake/tbl/metadata/m-del.avro", int64(len(mDelValid)), 1, 1, 2),
	}))

	makeMeta := func(ver int, snapList string) map[string]any {
		return map[string]any{
			"format-version":      ver,
			"table-uuid":          "rest-v3-dv",
			"location":            "s3://dv-lake/tbl",
			"current-schema-id":   0,
			"current-snapshot-id": 200,
			"default-spec-id":     0,
			"schemas": []map[string]any{{
				"schema-id": 0, "type": "struct",
				"fields": []map[string]any{{"id": 1, "name": "id", "required": true, "type": "long"}},
			}},
			"partition-specs": []map[string]any{
				{"spec-id": 0, "fields": []map[string]any{}},
				{"spec-id": 1, "fields": []map[string]any{}},
			},
			"snapshots": []map[string]any{
				{"snapshot-id": 100, "sequence-number": 1, "schema-id": 0, "manifest-list": "s3://dv-lake/tbl/metadata/snap-100.avro"},
				{"snapshot-id": 200, "sequence-number": 2, "schema-id": 0, "manifest-list": snapList},
			},
		}
	}
	validMeta := makeMeta(3, "s3://dv-lake/tbl/metadata/snap-200.avro")
	badTargetMeta := makeMeta(3, "s3://dv-lake/tbl/metadata/snap-bad.avro")
	badSpecMeta := makeMeta(3, "s3://dv-lake/tbl/metadata/snap-bad-spec.avro")
	v4Meta := makeMeta(4, "s3://dv-lake/tbl/metadata/snap-200.avro")

	validMetaRaw, _ := json.Marshal(validMeta)
	put("tbl/metadata/v1.metadata.json", validMetaRaw)
	put("tbl/metadata/version-hint.text", []byte("1\n"))
	badTargetRaw, _ := json.Marshal(badTargetMeta)
	put("bad/metadata/v1.metadata.json", badTargetRaw)
	put("bad/metadata/version-hint.text", []byte("1\n"))
	badSpecRaw, _ := json.Marshal(badSpecMeta)
	put("badspec/metadata/v1.metadata.json", badSpecRaw)
	put("badspec/metadata/version-hint.text", []byte("1\n"))
	v4Raw, _ := json.Marshal(v4Meta)
	put("v4/metadata/v1.metadata.json", v4Raw)
	put("v4/metadata/version-hint.text", []byte("1\n"))

	restHTTP := &http.Client{
		Transport: icebergTestRT(func(r *http.Request) (*http.Response, error) {
			respond := func(code int, body any) *http.Response {
				b, _ := json.Marshal(body)

				return &http.Response{
					StatusCode: code,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(bytes.NewReader(b)),
				}
			}
			switch r.URL.Path {
			case "/v1/config":
				return respond(http.StatusOK, map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}}), nil
			case "/v1/namespaces/ns/tables/valid_dv":
				return respond(http.StatusOK, map[string]any{
					"metadata-location": "s3://dv-lake/tbl/metadata/v1.metadata.json",
					"metadata":          validMeta,
				}), nil
			case "/v1/namespaces/ns/tables/bad_dv":
				return respond(http.StatusOK, map[string]any{
					"metadata-location": "s3://dv-lake/bad/metadata/v1.metadata.json",
					"metadata":          badTargetMeta,
				}), nil
			case "/v1/namespaces/ns/tables/bad_spec_dv":
				return respond(http.StatusOK, map[string]any{
					"metadata-location": "s3://dv-lake/badspec/metadata/v1.metadata.json",
					"metadata":          badSpecMeta,
				}), nil
			case "/v1/namespaces/ns/tables/v4_tbl":
				return respond(http.StatusOK, map[string]any{
					"metadata-location": "s3://dv-lake/v4/metadata/v1.metadata.json",
					"metadata":          v4Meta,
				}), nil
			default:
				return respond(http.StatusNotFound, map[string]string{"path": r.URL.Path}), nil
			}
		}),
	}

	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.Load.AllowedS3Buckets = []string{"dv-lake"}
	ingestCfg.Load.AllowedHTTPPrefixes = []string{"http://catalog.internal:8181"}

	srv, err := NewServerWithOptions(Config{DataDir: dataDir, Ingest: ingestCfg},
		WithLoadS3Factory(func(_ context.Context, bucket, _, _ string, _ bool) (objstore.Store, error) {
			if bucket != "dv-lake" {
				return nil, objstore.ErrAccessDenied
			}

			return nopCloseMemStore{memStore}, nil
		}),
		WithIcebergHTTPClient(restHTTP),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.closeDB() })

	doReq := func(method, target string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, bytes.NewReader(body))
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)

		return rec
	}

	deletedIDs := map[int64]bool{
		0: true, 1: true, 599: true, 600: true, 1199: true,
		1200: true, 1202: true, 1800: true, 1901: true, 2399: true,
	}
	want200 := make([]int64, 0, 2390)
	for id := range int64(2400) {
		if !deletedIDs[id] {
			want200 = append(want200, id)
		}
	}

	assertExactIDs := func(payload map[string]string, want []int64) {
		t.Helper()
		b, _ := json.Marshal(payload)
		r := doReq(http.MethodPost, "/api/v1/query", b)
		if r.Code != http.StatusOK {
			t.Fatalf("%v status=%d body=%s", payload, r.Code, r.Body.String())
		}
		var out struct {
			Data struct {
				Events []map[string]any `json:"events"`
			} `json:"data"`
		}
		if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if len(out.Data.Events) != len(want) {
			t.Fatalf("%v: got %d events, want %d", payload, len(out.Data.Events), len(want))
		}
		for i, w := range want {
			if got := int64(out.Data.Events[i]["id"].(float64)); got != w {
				t.Fatalf("%v row %d: got %d, want %d", payload, i, got, w)
			}
		}
	}
	assertCount := func(payload map[string]string, want int64) {
		t.Helper()
		b, _ := json.Marshal(payload)
		r := doReq(http.MethodPost, "/api/v1/query", b)
		if r.Code != http.StatusOK {
			t.Fatalf("%v status=%d body=%s", payload, r.Code, r.Body.String())
		}
		var out struct {
			Data struct {
				Rows [][]any `json:"rows"`
			} `json:"data"`
		}
		if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil || len(out.Data.Rows) != 1 {
			t.Fatalf("decode count: %v body=%s", err, r.Body.String())
		}
		if got := int64(out.Data.Rows[0][0].(float64)); got != want {
			t.Fatalf("%v: got count=%d, want %d", payload, got, want)
		}
	}

	// Positive: REST and direct S3, SQL and PPL, exact 2,390 surviving row IDs + time travel (2,400 rows).
	assertExactIDs(map[string]string{"lang": "sql", "query": `SELECT id FROM "iceberg:rest://catalog.internal:8181/ns.valid_dv" ORDER BY id LIMIT 3000`}, want200)
	assertExactIDs(map[string]string{"query": `source="iceberg://dv-lake/tbl" | fields id | sort id | head 3000`}, want200)
	assertCount(map[string]string{"lang": "sql", "query": `SELECT count(*) FROM "iceberg:rest://catalog.internal:8181/ns.valid_dv@snapshot=100"`}, 2400)
	assertCount(map[string]string{"query": `source="iceberg://dv-lake/tbl@snapshot=100" | stats count()`}, 2400)

	// Negative: mutated DV wrong-target offset, mismatched DV partition_spec_id, and unsupported format-version 4 MUST fail on both REST and direct paths.
	for _, q := range []map[string]string{
		{"lang": "sql", "query": `SELECT count(*) FROM "iceberg:rest://catalog.internal:8181/ns.bad_dv"`},
		{"lang": "sql", "query": `SELECT count(*) FROM "iceberg://dv-lake/bad"`},
		{"lang": "sql", "query": `SELECT count(*) FROM "iceberg:rest://catalog.internal:8181/ns.bad_spec_dv"`},
		{"query": `source="iceberg://dv-lake/badspec" | stats count()`},
		{"lang": "sql", "query": `SELECT count(*) FROM "iceberg:rest://catalog.internal:8181/ns.v4_tbl"`},
		{"lang": "sql", "query": `SELECT count(*) FROM "iceberg://dv-lake/v4"`},
	} {
		b, _ := json.Marshal(q)
		if r := doReq(http.MethodPost, "/api/v1/query", b); r.Code == http.StatusOK {
			t.Fatalf("%v: expected error status, got 200: %s", q, r.Body.String())
		}
	}
}
