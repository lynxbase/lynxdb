package rest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	lakecatalog "github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type nopCloseMemStore struct{ objstore.Store }

func (nopCloseMemStore) Close() error { return nil }

type icebergTestRT func(*http.Request) (*http.Response, error)

func (f icebergTestRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestIcebergDirectS3AndRESTCatalogExternalTables(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "db")

	// Build historical data-only snapshots and v3 DV snapshots in MemStore.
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

	// Two same-sized valid DVs in a single Puffin. Snapshot 300 uses the
	// correct blob, while snapshot 400 points at the other data file's blob.
	a, b := roaring64.New(), roaring64.New()
	a.Add(0)
	b.Add(1)
	target := "s3://test-bucket/warehouse/otel/logs/data/f1.parquet"
	puffin, offs, err := lakecatalog.EncodePuffinDeletionVectors([]lakecatalog.PuffinDeletionVectorEntry{
		{ReferencedDataFile: target, SnapshotID: -1, SequenceNumber: -1, Bitmap: a},
		{ReferencedDataFile: "s3://test-bucket/warehouse/otel/logs/data/f2.parquet", SnapshotID: -1, SequenceNumber: -1, Bitmap: b},
	})
	if err != nil {
		t.Fatal(err)
	}
	if offs[0][1] != offs[1][1] {
		t.Fatal("expected equal-sized test DVs")
	}
	put("warehouse/otel/logs/data/dv.puffin", puffin)
	dvSchema := `{"type":"record","name":"manifest_entry","fields":[
		{"name":"status","type":"int"},{"name":"sequence_number","type":"long"},
		{"name":"data_file","type":{"type":"record","name":"dv_file","fields":[
			{"name":"content","type":"int"},{"name":"file_path","type":"string"},{"name":"file_format","type":"string"},
			{"name":"record_count","type":"long"},{"name":"file_size_in_bytes","type":"long"},
			{"name":"referenced_data_file","type":"string"},{"name":"content_offset","type":"long"},{"name":"content_size_in_bytes","type":"long"}
		]}}
	]}`
	encDV := func(off [2]int64) []byte {
		var r []byte
		r = binary.AppendVarint(r, 1)
		r = binary.AppendVarint(r, 3)
		r = binary.AppendVarint(r, 1)
		r = encStr(r, "s3://test-bucket/warehouse/otel/logs/data/dv.puffin")
		r = encStr(r, "PUFFIN")
		r = binary.AppendVarint(r, 1)
		r = binary.AppendVarint(r, int64(len(puffin)))
		r = encStr(r, target)
		r = binary.AppendVarint(r, off[0])
		r = binary.AppendVarint(r, off[1])
		return r
	}
	put("warehouse/otel/logs/metadata/dv-valid.avro", writeOCF(dvSchema, [][]byte{encDV(offs[0])}))
	put("warehouse/otel/logs/metadata/dv-invalid.avro", writeOCF(dvSchema, [][]byte{encDV(offs[1])}))
	put("warehouse/otel/logs/metadata/dv-duplicate.avro", writeOCF(dvSchema, [][]byte{encDV(offs[0]), encDV(offs[0])}))
	encDeleteML := func(p string) []byte {
		r := encStr(nil, p)
		r = binary.AppendVarint(r, 1)
		r = binary.AppendVarint(r, 3)
		return r
	}
	for _, s := range []struct {
		id   string
		name string
	}{{"300", "dv-valid"}, {"400", "dv-invalid"}, {"500", "dv-duplicate"}} {
		put("warehouse/otel/logs/metadata/snap-"+s.id+".avro", writeOCF(mlSchema, [][]byte{
			encML("s3://test-bucket/warehouse/otel/logs/metadata/m1.avro", 1),
			encML("s3://test-bucket/warehouse/otel/logs/metadata/m2.avro", 2),
			encDeleteML("s3://test-bucket/warehouse/otel/logs/metadata/" + s.name + ".avro"),
		}))
	}

	metaDoc := map[string]any{
		"format-version":      3,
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
			{"snapshot-id": 300, "sequence-number": 3, "schema-id": 0, "manifest-list": "s3://test-bucket/warehouse/otel/logs/metadata/snap-300.avro"},
			{"snapshot-id": 400, "sequence-number": 4, "schema-id": 0, "manifest-list": "s3://test-bucket/warehouse/otel/logs/metadata/snap-400.avro"},
			{"snapshot-id": 500, "sequence-number": 5, "schema-id": 0, "manifest-list": "s3://test-bucket/warehouse/otel/logs/metadata/snap-500.avro"},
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

	// Verify both direct and REST entrypoints reject bad metadata (same
	// cardinality, same frame size, valid CRC). Query good first to warm caches.
	for _, uri := range []string{"iceberg://test-bucket/warehouse/otel/logs", "iceberg:rest://catalog.internal:8181/otel.logs", "otel_iceberg"} {
		if got := runPPLCount(`source="` + uri + `@snapshot=300" | stats count()`); got != 2 {
			t.Fatalf("valid DV %s count=%v", uri, got)
		}
		for _, snap := range []string{"400", "500"} {
			q, _ := json.Marshal(map[string]string{"query": `source="` + uri + `@snapshot=` + snap + `" | stats count()`})
			r := doReq(http.MethodPost, "/api/v1/query", q)
			if r.Code == http.StatusOK || !strings.Contains(r.Body.String(), "deletion-vector") {
				t.Fatalf("bad DV %s snapshot %s status=%d body=%s", uri, snap, r.Code, r.Body.String())
			}
		}
	}

	for _, uri := range []string{"iceberg://test-bucket/warehouse/otel/logs", "iceberg:rest://catalog.internal:8181/otel.logs", "otel_iceberg"} {
		for _, snap := range []string{"300", "400"} {
			q, _ := json.Marshal(map[string]string{"query": `SELECT count(*) FROM "` + uri + `@snapshot=` + snap + `"`})
			r := doReq(http.MethodPost, "/api/v1/sql", q)
			if snap == "400" {
				if r.Code == http.StatusOK || !strings.Contains(r.Body.String(), "deletion-vector") {
					t.Fatalf("SQL bad DV %s status=%d body=%s", uri, r.Code, r.Body.String())
				}
				continue
			}
			var out struct {
				Data struct {
					Rows [][]any `json:"rows"`
				} `json:"data"`
			}
			if r.Code != http.StatusOK || json.Unmarshal(r.Body.Bytes(), &out) != nil || len(out.Data.Rows) != 1 || out.Data.Rows[0][0] != float64(2) {
				t.Fatalf("SQL valid DV %s status=%d body=%s", uri, r.Code, r.Body.String())
			}
		}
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
