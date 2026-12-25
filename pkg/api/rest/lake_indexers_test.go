package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer/kafkaproto"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

type stubRESTSQSClient struct {
	mu   sync.Mutex
	msgs []indexer.SQSMessage
}

func (c *stubRESTSQSClient) ReceiveMessages(ctx context.Context, req indexer.SQSReceiveRequest) ([]indexer.SQSMessage, error) {
	c.mu.Lock()
	if len(c.msgs) > 0 {
		maxN := req.MaxNumberOfMsgs
		if maxN <= 0 {
			maxN = 1
		}
		n := min(maxN, len(c.msgs))
		out := append([]indexer.SQSMessage(nil), c.msgs[:n]...)
		c.msgs = c.msgs[n:]
		c.mu.Unlock()

		return out, nil
	}
	c.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(20 * time.Millisecond):
		return nil, nil
	}
}

func (c *stubRESTSQSClient) DeleteMessage(_ context.Context, _, _ string) error { return nil }
func (c *stubRESTSQSClient) ChangeMessageVisibility(_ context.Context, _, _ string, _ int) error {
	return nil
}
func (c *stubRESTSQSClient) GetQueueDepth(_ context.Context, _ string) (int64, int64, error) {
	return 7, 0, nil
}

type stubRESTKafkaConsumer struct {
	mu     sync.Mutex
	paused []int32
}

func (k *stubRESTKafkaConsumer) Poll(ctx context.Context, maxRecords int) ([]kafkaproto.Record, []kafkaproto.PartitionHighWatermark, error) {
	hwm := []kafkaproto.PartitionHighWatermark{{Partition: 0, HighWatermark: 25}}
	if maxRecords <= 0 {
		return nil, hwm, nil
	}
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-time.After(20 * time.Millisecond):
		return nil, hwm, nil
	}
}

func (k *stubRESTKafkaConsumer) Pause(parts []int32) {
	k.mu.Lock()
	k.paused = append([]int32(nil), parts...)
	k.mu.Unlock()
}

func (k *stubRESTKafkaConsumer) Resume(_ []int32) {
	k.mu.Lock()
	k.paused = nil
	k.mu.Unlock()
}

func (k *stubRESTKafkaConsumer) Paused() []int32 {
	k.mu.Lock()
	defer k.mu.Unlock()

	return append([]int32(nil), k.paused...)
}

func (k *stubRESTKafkaConsumer) CommitOffsets(_ context.Context, _ map[int32]int64) error { return nil }
func (k *stubRESTKafkaConsumer) ProduceDLQ(_ context.Context, _ string, _ []byte, _ []byte, _ []kafkaproto.Header) error {
	return nil
}
func (k *stubRESTKafkaConsumer) Ping(_ context.Context) error { return nil }
func (k *stubRESTKafkaConsumer) Close() error                 { return nil }

func buildTestParquetBytes(t *testing.T, n int) []byte {
	t.Helper()
	type row struct {
		Timestamp int64  `parquet:"timestamp,timestamp(nanosecond)"`
		Service   string `parquet:"service,dict"`
		Body      string `parquet:"body"`
	}
	var buf bytes.Buffer
	pw := parquet.NewGenericWriter[row](&buf)
	rows := make([]row, n)
	for i := range rows {
		rows[i] = row{
			Timestamp: int64(1_700_000_000)*1e9 + int64(i)*1e6,
			Service:   "payments",
			Body:      "processed transaction record payload " + strings.Repeat("x", 24),
		}
	}
	if _, err := pw.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes()
}

func doInProcessHTTP(t *testing.T, h http.Handler, method, path, token, body string) (int, []byte) {
	t.Helper()
	var rdr io.Reader = http.NoBody
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, rdr)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	return rec.Code, rec.Body.Bytes()
}

func TestLakeIndexersControlPlaneRESTAndAuthAndMetrics(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	ks, err := auth.OpenKeyStore(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ks.Close() })

	rootKey, err := ks.CreateKey("root", true)
	if err != nil {
		t.Fatal(err)
	}
	ingestKey, queryKey := scopedKeys(t, ks)

	pqBytes := buildTestParquetBytes(t, 2400)
	buckets := map[string]*objstore.MemStore{
		"my-lake":    objstore.NewMemStore(),
		"my-indexes": objstore.NewMemStore(),
	}
	meta, err := buckets["my-lake"].Put(context.Background(), "otel/part-0001.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buckets["my-lake"].Put(context.Background(), "iceberg/data/part-0002.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{}); err != nil {
		t.Fatal(err)
	}

	sqsStub := &stubRESTSQSClient{
		msgs: []indexer.SQSMessage{
			{
				MessageID:     "m1",
				ReceiptHandle: "rh1",
				ReceiveCount:  1,
				Body:          `{"source":"aws.s3","detail-type":"Object Created","detail":{"bucket":{"name":"my-lake"},"object":{"key":"otel/part-0001.parquet","size":` + jsonNumber(meta.Size) + `,"etag":"` + meta.ETag + `"}}}`,
			},
		},
	}

	enabled := true
	lakeCfg := config.LakeConfig{
		Credentials: map[string]config.LakeCredentialConfig{
			"prod_kafka": {
				SASLMechanism: "SCRAM-SHA-256",
				SASLUsername:  "lynx",
				SASLPassword:  "super-secret-kafka-pw",
			},
			"prod_s3": {
				Region:          "eu-north-1",
				AccessKeyID:     "AKIAEXAMPLE",
				SecretAccessKey: "super-secret-aws-key",
			},
		},
		Indexers: []config.LakeIndexerConfig{
			{
				Name:    "iceberg-kafka-s3",
				Enabled: &enabled,
				Queue: config.LakeQueueConfig{
					Type: "kafka",
					Kafka: &config.LakeKafkaQueueConfig{
						Brokers:     []string{"kafka-1.internal:9092"},
						Topic:       "lake.parquet.created",
						GroupID:     "lynxdb-lake-indexer-iceberg",
						Format:      "lynxdb_v1",
						DLQTopic:    "lake.parquet.dlq",
						Credentials: "prod_kafka",
					},
				},
				Source: config.LakeSourceConfig{
					Bucket:      "my-lake",
					Prefix:      "iceberg/data/",
					Region:      "eu-north-1",
					Credentials: "prod_s3",
				},
				SidecarStore: config.LakeSidecarStoreConfig{
					Type: "s3",
					S3: &config.LakeS3SidecarStoreConfig{
						Bucket: "my-indexes",
						Prefix: "iceberg/",
					},
				},
				Options: config.LakeIndexerOptionsConfig{
					Workers:               2,
					MaxMemory:             config.ByteSize(64 << 20),
					MaxOverhead:           0.5,
					Puffin:                true,
					AckMode:               "manifest",
					ManifestFlushEvery:    8,
					ManifestFlushInterval: config.Duration(5 * time.Second),
				},
			},
		},
	}

	srv, err := PrepareServerWithOptions(Config{
		DataDir:  dataDir,
		KeyStore: ks,
		Lake:     lakeCfg,
		Logger:   testLogger(),
	}, WithLakeIndexerFactories(
		func(_ context.Context, cfg s3.Config) (objstore.Store, error) {
			st, ok := buckets[cfg.Bucket]
			if !ok {
				st = objstore.NewMemStore()
			}
			// Return a non-closing view so dynamic worker restarts don't wipe test MemStores.
			return nopCloseStore{Store: st}, nil
		},
		func(_ indexer.HTTPSQSClientConfig) (indexer.SQSClient, error) {
			return sqsStub, nil
		},
		func(cfg kafkaproto.ConsumerConfig) (indexer.KafkaConsumer, error) {
			if cfg.OnPartitionsAssigned != nil {
				cfg.OnPartitionsAssigned(context.Background(), []int32{0}, map[int32]int64{0: 10})
			}

			return &stubRESTKafkaConsumer{}, nil
		},
	))
	if err != nil {
		t.Fatalf("PrepareServerWithOptions: %v", err)
	}
	if err := srv.openDatabase(); err != nil {
		t.Fatalf("openDatabase: %v", err)
	}
	srv.attachSystemHooks(srv.db)
	t.Cleanup(func() {
		srv.cancelLakeJobs()
		_ = srv.db.Close()
	})
	srv.lakeStoreFactory = func(_ context.Context, _ LakeIndexRequest) (objstore.Store, objstore.Store, func(), error) {
		return nopCloseStore{Store: buckets["my-lake"]}, nil, nil, nil
	}

	h := srv.httpServer.Handler

	// 1. Auth scope checks: query key can GET list/status, cannot PUT/DELETE/POST lifecycle.
	code, listRaw := doInProcessHTTP(t, h, http.MethodGet, "/api/v1/lake/indexers", queryKey.Token, "")
	if code != http.StatusOK {
		t.Fatalf("GET /api/v1/lake/indexers with query key = %d, body=%s", code, listRaw)
	}
	if strings.Contains(string(listRaw), "super-secret") {
		t.Fatalf("secret leaked in GET /api/v1/lake/indexers: %s", listRaw)
	}

	code, detailRaw := doInProcessHTTP(t, h, http.MethodGet, "/api/v1/lake/indexers/iceberg-kafka-s3", queryKey.Token, "")
	if code != http.StatusOK {
		t.Fatalf("GET /api/v1/lake/indexers/iceberg-kafka-s3 = %d, body=%s", code, detailRaw)
	}
	if !strings.Contains(string(detailRaw), `"origin":"config"`) ||
		!strings.Contains(string(detailRaw), `"sasl_password":"****"`) {
		t.Fatalf("expected origin=config and masked sasl_password in detail response: %s", detailRaw)
	}

	if c, _ := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/indexers/iceberg-kafka-s3/pause", queryKey.Token, ""); c != http.StatusForbidden {
		t.Fatalf("query key POST pause = %d, want 403", c)
	}
	if c, _ := doInProcessHTTP(t, h, http.MethodGet, "/api/v1/lake/indexers", ingestKey.Token, ""); c != http.StatusForbidden {
		t.Fatalf("ingest key GET indexers = %d, want 403", c)
	}

	// 2. Config-defined worker cannot be overwritten or deleted via REST (409 Conflict).
	dynSQSBody := `{
		"enabled": true,
		"queue": {
			"type": "sqs",
			"queue_url": "https://sqs.eu-north-1.amazonaws.com/123456789012/lynx-otel",
			"region": "eu-north-1",
			"credentials": "prod_s3"
		},
		"source": {
			"bucket": "my-lake",
			"prefix": "otel/",
			"credentials": "prod_s3"
		},
		"sidecar_store": {
			"type": "local",
			"dir": "otel_dyn"
		},
		"options": {
			"workers": 2,
			"max_memory": "64mb",
			"max_overhead": 0.5,
			"ack_mode": "manifest",
			"manifest_flush_every": 1,
			"manifest_flush_interval": "50ms"
		}
	}`
	if c, _ := doInProcessHTTP(t, h, http.MethodPut, "/api/v1/lake/indexers/iceberg-kafka-s3", rootKey.Token, dynSQSBody); c != http.StatusConflict {
		t.Fatalf("PUT on origin=config indexer = %d, want 409", c)
	}
	if c, _ := doInProcessHTTP(t, h, http.MethodDelete, "/api/v1/lake/indexers/iceberg-kafka-s3", rootKey.Token, ""); c != http.StatusConflict {
		t.Fatalf("DELETE on origin=config indexer = %d, want 409", c)
	}

	// 3. Create dynamic SQS worker storing sidecars locally -> 201 Created, wait for SQS event to index.
	code, createRaw := doInProcessHTTP(t, h, http.MethodPut, "/api/v1/lake/indexers/otel-sqs-local", rootKey.Token, dynSQSBody)
	if code != http.StatusCreated {
		t.Fatalf("PUT dynamic indexer = %d, want 201, body=%s", code, createRaw)
	}
	if _, serr := os.Stat(filepath.Join(dataDir, "lake_indexers.json")); serr != nil {
		t.Fatalf("expected persisted lake_indexers.json: %v", serr)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, raw := doInProcessHTTP(t, h, http.MethodGet, "/api/v1/lake/indexers/otel-sqs-local", rootKey.Token, "")
		if strings.Contains(string(raw), `"files_indexed":1`) && strings.Contains(string(raw), `"manifest_epoch":1`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 4. Pause, Resume, Flush, Backfill lifecycle endpoints.
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/indexers/otel-sqs-local/pause", rootKey.Token, ""); c != http.StatusOK || !strings.Contains(string(raw), `"state":"paused"`) {
		t.Fatalf("POST pause = %d, body=%s", c, raw)
	}
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/indexers/otel-sqs-local/resume", rootKey.Token, ""); c != http.StatusOK || strings.Contains(string(raw), `"state":"paused"`) {
		t.Fatalf("POST resume = %d, body=%s", c, raw)
	}
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/indexers/otel-sqs-local/flush", rootKey.Token, ""); c != http.StatusOK {
		t.Fatalf("POST flush = %d, body=%s", c, raw)
	}
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/indexers/iceberg-kafka-s3/backfill", rootKey.Token, ""); c != http.StatusOK || !strings.Contains(string(raw), `"files_indexed":1`) {
		t.Fatalf("POST backfill = %d, body=%s", c, raw)
	}

	// 5. Query virtual system.lake_indexers over /api/v1/sql using query-scoped token.
	sqlCode, sqlRaw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", queryKey.Token,
		`{"query":"SELECT name, origin, queue_type, files_indexed FROM system.lake_indexers ORDER BY name"}`)
	if sqlCode != http.StatusOK {
		t.Fatalf("POST /api/v1/sql system.lake_indexers = %d, body=%s", sqlCode, sqlRaw)
	}
	if !strings.Contains(string(sqlRaw), "iceberg-kafka-s3") || !strings.Contains(string(sqlRaw), "otel-sqs-local") {
		t.Fatalf("unexpected system.lake_indexers SQL output: %s", sqlRaw)
	}

	// 6. Verify Prometheus /metrics exports all 6 lynxdb_lake_indexer_* metric families.
	mCode, mRaw := doInProcessHTTP(t, h, http.MethodGet, "/metrics", rootKey.Token, "")
	if mCode != http.StatusOK {
		t.Fatalf("GET /metrics = %d", mCode)
	}
	mText := string(mRaw)
	for _, metricName := range []string{
		"lynxdb_lake_indexer_state",
		"lynxdb_lake_indexer_inflight",
		"lynxdb_lake_indexer_lag",
		"lynxdb_lake_indexer_events_total",
		"lynxdb_lake_indexer_manifest_flush_seconds",
		"lynxdb_lake_indexer_manifest_epoch",
	} {
		if !strings.Contains(mText, metricName) {
			t.Fatalf("/metrics missing %q:\n%s", metricName, mText)
		}
	}

	// 7. One-shot POST /api/v1/lake/index with index_dir (mutual exclusivity, file:// rejection, relative path).
	if c, _ := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/index", rootKey.Token,
		`{"source_uri":"s3://my-lake/otel/","index_prefix":"s3://my-indexes/a/","index_dir":"b"}`); c != http.StatusBadRequest {
		t.Fatalf("mutually exclusive index_prefix+index_dir = %d, want 400", c)
	}
	if c, _ := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/index", rootKey.Token,
		`{"source_uri":"s3://my-lake/otel/","index_dir":"file:///tmp/idx"}`); c != http.StatusBadRequest {
		t.Fatalf("file:// index_dir = %d, want 400", c)
	}
	absDir := filepath.Join(t.TempDir(), "abs_idx")
	if c, _ := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/index", ingestKey.Token,
		`{"source_uri":"s3://my-lake/otel/","index_dir":`+quoteJSON(absDir)+`}`); c != http.StatusForbidden {
		t.Fatalf("ingest key absolute index_dir = %d, want 403", c)
	}
	jobCode, jobRaw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/lake/index", ingestKey.Token,
		`{"source_uri":"s3://my-lake/otel/","index_dir":"oneshot_otel","max_overhead":0.5}`)
	if jobCode != http.StatusAccepted {
		t.Fatalf("ingest key relative index_dir = %d, body=%s", jobCode, jobRaw)
	}
	var jobEnv struct {
		Data struct {
			JobID string `json:"job_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(jobRaw, &jobEnv); err != nil {
		t.Fatal(err)
	}
	jobDeadline := time.Now().Add(5 * time.Second)
	var finalJobRaw []byte
	for time.Now().Before(jobDeadline) {
		_, finalJobRaw = doInProcessHTTP(t, h, http.MethodGet, "/api/v1/query/jobs/"+jobEnv.Data.JobID, rootKey.Token, "")
		if strings.Contains(string(finalJobRaw), `"status":"done"`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(string(finalJobRaw), `"status":"done"`) {
		t.Fatalf("expected one-shot index_dir job to finish with status=done, got: %s", finalJobRaw)
	}
	if _, serr := os.Stat(filepath.Join(dataDir, "lake_indexes", "oneshot_otel", "v1", "_lxidx_manifest", "CURRENT")); serr != nil {
		t.Fatalf("expected local CURRENT manifest from POST /api/v1/lake/index index_dir: %v", serr)
	}

	// 8. Delete dynamic worker -> 200 OK, subsequent GET -> 404.
	if c, _ := doInProcessHTTP(t, h, http.MethodDelete, "/api/v1/lake/indexers/otel-sqs-local", rootKey.Token, ""); c != http.StatusOK {
		t.Fatalf("DELETE dynamic indexer = %d, want 200", c)
	}
	if c, _ := doInProcessHTTP(t, h, http.MethodGet, "/api/v1/lake/indexers/otel-sqs-local", rootKey.Token, ""); c != http.StatusNotFound {
		t.Fatalf("GET deleted indexer = %d, want 404", c)
	}

	// 9. SQL Control Plane: inline secret rejection, RBAC, CREATE/ALTER/SYSTEM/SHOW/DROP across /api/v1/sql, /api/v1/query/stream, and /ch.
	badSecretSQL := `{"query":"CREATE LAKE INDEXER bad_sql SOURCE SQS (queue_url = 'https://sqs.eu-north-1.amazonaws.com/1/q', secret_access_key = 'plaintext') READ FROM S3 (bucket = 'my-lake') STORE SIDECARS LOCAL (dir = 'bad')"}`
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", rootKey.Token, badSecretSQL); c != http.StatusBadRequest || !strings.Contains(string(raw), "inline secret literal") {
		t.Fatalf("expected 400 inline secret rejection, got %d: %s", c, raw)
	}

	createSQL := `CREATE LAKE INDEXER sql_otel
SOURCE SQS (
    queue_url = 'https://sqs.eu-north-1.amazonaws.com/123456789012/sql-otel',
    region = 'eu-north-1',
    format = 'aws_eventbridge',
    credentials = 'prod_s3'
)
READ FROM S3 (
    bucket = 'my-lake',
    prefix = 'otel/',
    credentials = 'prod_s3'
)
STORE SIDECARS LOCAL (
    dir = 'sql_otel'
)
SETTINGS (
    workers = 2,
    max_memory = '64mb',
    max_overhead = 0.5,
    ack_mode = 'manifest',
    manifest_flush_every = 4,
    manifest_flush_interval = '1s'
)`

	// Query-scoped key cannot execute CREATE LAKE INDEXER on /api/v1/sql or /ch.
	if c, _ := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", queryKey.Token, `{"query":`+quoteJSON(createSQL)+`}`); c != http.StatusForbidden {
		t.Fatalf("query key CREATE LAKE INDEXER on /api/v1/sql = %d, want 403", c)
	}
	if c, _ := doInProcessHTTP(t, h, http.MethodPost, "/ch", queryKey.Token, createSQL); c != http.StatusForbidden {
		t.Fatalf("query key CREATE LAKE INDEXER on /ch = %d, want 403", c)
	}

	// Admin creates dynamic indexer via SQL.
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", rootKey.Token, `{"query":`+quoteJSON(createSQL)+`}`); c != http.StatusOK {
		t.Fatalf("admin CREATE LAKE INDEXER = %d, body=%s", c, raw)
	}

	// Query-scoped key can run SHOW LAKE INDEXERS and SHOW CREATE LAKE INDEXER (redacted!), including over /api/v1/query/stream and /ch.
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", queryKey.Token, `{"query":"SHOW LAKE INDEXERS LIKE 'sql_%'"}`); c != http.StatusOK || !strings.Contains(string(raw), "sql_otel") {
		t.Fatalf("SHOW LAKE INDEXERS LIKE = %d, body=%s", c, raw)
	}
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/query/stream", queryKey.Token, `{"query":"SHOW CREATE LAKE INDEXER iceberg-kafka-s3","lang":"auto"}`); c != http.StatusOK || strings.Contains(string(raw), "super-secret") || !strings.Contains(string(raw), "CREATE LAKE INDEXER iceberg-kafka-s3") {
		t.Fatalf("stream SHOW CREATE LAKE INDEXER = %d, body=%s", c, raw)
	}
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/ch?default_format=JSONCompact", queryKey.Token, "SHOW LAKE INDEXERS"); c != http.StatusOK || !strings.Contains(string(raw), "sql_otel") {
		t.Fatalf("/ch SHOW LAKE INDEXERS = %d, body=%s", c, raw)
	}

	// SQL introspection over system.lake_indexer_offsets (Kafka partition watermarks).
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", queryKey.Token,
		`{"query":"SELECT indexer, partition, committed_offset, high_watermark, lag FROM system.lake_indexer_offsets WHERE indexer = 'iceberg-kafka-s3'"}`); c != http.StatusOK || !strings.Contains(string(raw), "iceberg-kafka-s3") {
		t.Fatalf("SELECT system.lake_indexer_offsets = %d, body=%s", c, raw)
	}

	// ALTER, SYSTEM PAUSE, SYSTEM RESUME, SYSTEM FLUSH, SYSTEM BACKFILL, and DROP via SQL.
	for _, stmt := range []string{
		"ALTER LAKE INDEXER sql_otel SET workers = 4, max_memory = '128mb'",
		"SYSTEM PAUSE LAKE INDEXER sql_otel",
		"SYSTEM RESUME LAKE INDEXER sql_otel",
		"SYSTEM FLUSH LAKE INDEXER sql_otel",
		"SYSTEM BACKFILL LAKE INDEXER sql_otel",
	} {
		if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/query", rootKey.Token, `{"query":`+quoteJSON(stmt)+`,"lang":"auto"}`); c != http.StatusOK {
			t.Fatalf("SQL %q = %d, body=%s", stmt, c, raw)
		}
	}

	// Dropping a YAML config-defined indexer via SQL returns 409 Conflict.
	if c, _ := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", rootKey.Token, `{"query":"DROP LAKE INDEXER iceberg-kafka-s3"}`); c != http.StatusConflict {
		t.Fatalf("SQL DROP config indexer = %d, want 409", c)
	}
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", rootKey.Token, `{"query":"DROP LAKE INDEXER sql_otel"}`); c != http.StatusOK {
		t.Fatalf("SQL DROP dynamic indexer = %d, body=%s", c, raw)
	}
	if c, raw := doInProcessHTTP(t, h, http.MethodPost, "/api/v1/sql", rootKey.Token, `{"query":"DROP LAKE INDEXER IF EXISTS sql_otel"}`); c != http.StatusOK {
		t.Fatalf("SQL DROP IF EXISTS = %d, body=%s", c, raw)
	}
}

type nopCloseStore struct {
	objstore.Store
}

func (nopCloseStore) Close() error { return nil }

func jsonNumber(v int64) string {
	b, _ := json.Marshal(v)

	return string(b)
}

func quoteJSON(s string) string {
	b, _ := json.Marshal(s)

	return string(b)
}
