package sql

import (
	"strings"
	"testing"
)

func TestCompileLakeIndexerSQL_ValidStatements(t *testing.T) {
	t.Parallel()

	kafkaCreate := `
CREATE LAKE INDEXER otel_kafka
SOURCE KAFKA (
    brokers = 'kafka-1.internal:9092,kafka-2.internal:9092',
    topic = 'lake.parquet.created',
    group_id = 'lynxdb-otel-indexer',
    format = 'lynxdb_v1',
    dlq_topic = 'lake.parquet.dlq',
    credentials = 'prod_kafka'
)
READ FROM S3 (
    bucket = 'my-lake',
    prefix = 'otel/',
    region = 'eu-north-1',
    credentials = 'prod_s3'
)
STORE SIDECARS LOCAL (
    dir = 'otel'
)
SETTINGS (
    workers = 8,
    max_memory = '2gb',
    max_overhead = 0.055,
    vblock_rows = 16384,
    puffin = false,
    time_fields = ['timestamp', 'time_unix_nano'],
    ack_mode = 'manifest',
    manifest_flush_every = 64,
    manifest_flush_interval = '10s'
);`

	res, err := Compile(kafkaCreate)
	if err != nil {
		t.Fatalf("Compile(kafkaCreate): %v", err)
	}
	if res.LakeIndexerOp == nil || res.LakeIndexerOp.Kind != LakeIndexerOpCreate {
		t.Fatalf("unexpected LakeIndexerOp: %+v", res.LakeIndexerOp)
	}
	if !res.LakeIndexerOp.IsMutation() {
		t.Fatal("expected CREATE LAKE INDEXER to be a mutation")
	}
	spec := res.LakeIndexerOp.Create
	if spec.QueueType != "kafka" || len(spec.Brokers) != 2 || spec.QueueCredentials != "prod_kafka" {
		t.Fatalf("unexpected kafka create spec: %+v", spec)
	}
	if spec.SidecarStoreType != "local" || spec.LocalDir != "otel" {
		t.Fatalf("unexpected local sidecar spec: %+v", spec)
	}

	sqsCreateEnv := `
CREATE OR REPLACE LAKE INDEXER billing-sqs
SOURCE SQS (
    queue_url = 'https://sqs.eu-north-1.amazonaws.com/123456789012/lake-events',
    region = 'eu-north-1',
    format = 'aws_eventbridge',
    visibility_timeout = '300s',
    access_key_id = env('AWS_ACCESS_KEY_ID'),
    secret_access_key = env('AWS_SECRET_ACCESS_KEY')
)
READ FROM S3 (
    bucket = 'my-lake',
    prefix = 'billing/'
)
STORE SIDECARS S3 (
    bucket = 'my-indexes',
    prefix = 'billing/'
);`

	resSQS, err := Compile(sqsCreateEnv)
	if err != nil {
		t.Fatalf("Compile(sqsCreateEnv): %v", err)
	}
	if resSQS.LakeIndexerOp.Name != "billing-sqs" || !resSQS.LakeIndexerOp.OrReplace {
		t.Fatalf("unexpected SQS op metadata: %+v", resSQS.LakeIndexerOp)
	}
	if resSQS.LakeIndexerOp.Create.QueueSecretKey != "${AWS_SECRET_ACCESS_KEY}" {
		t.Fatalf("QueueSecretKey = %q, want ${AWS_SECRET_ACCESS_KEY}", resSQS.LakeIndexerOp.Create.QueueSecretKey)
	}

	validStmts := []struct {
		sql      string
		wantKind LakeIndexerOpKind
		mutation bool
	}{
		{"ALTER LAKE INDEXER otel_kafka SET workers = 16, max_memory = '4gb'", LakeIndexerOpAlter, true},
		{"SYSTEM PAUSE LAKE INDEXER otel_kafka", LakeIndexerOpPause, true},
		{"SYSTEM RESUME LAKE INDEXER otel_kafka", LakeIndexerOpResume, true},
		{"SYSTEM FLUSH LAKE INDEXER otel_kafka", LakeIndexerOpFlush, true},
		{"SYSTEM BACKFILL LAKE INDEXER otel_kafka", LakeIndexerOpBackfill, true},
		{"DROP LAKE INDEXER IF EXISTS otel_kafka", LakeIndexerOpDrop, true},
		{"SHOW LAKE INDEXERS", LakeIndexerOpShow, false},
		{"SHOW LAKE INDEXERS LIKE 'otel_%'", LakeIndexerOpShow, false},
		{"SHOW CREATE LAKE INDEXER iceberg-kafka-s3", LakeIndexerOpShowCreate, false},
		{`SHOW CREATE LAKE INDEXER "iceberg-kafka-s3"`, LakeIndexerOpShowCreate, false},
	}

	for _, tc := range validStmts {
		r, cerr := Compile(tc.sql)
		if cerr != nil {
			t.Fatalf("Compile(%q) failed: %v", tc.sql, cerr)
		}
		if r.LakeIndexerOp == nil || r.LakeIndexerOp.Kind != tc.wantKind {
			t.Fatalf("Compile(%q) op = %+v, want kind %v", tc.sql, r.LakeIndexerOp, tc.wantKind)
		}
		if r.LakeIndexerOp.IsMutation() != tc.mutation {
			t.Fatalf("Compile(%q) IsMutation = %v, want %v", tc.sql, r.LakeIndexerOp.IsMutation(), tc.mutation)
		}
	}
}

func TestCompileLakeIndexerSQL_RejectsInlineSecretsAndInvalidConfigs(t *testing.T) {
	t.Parallel()

	invalidCases := []struct {
		name    string
		sql     string
		wantSub string
	}{
		{
			name: "inline kafka sasl_password rejected",
			sql: `CREATE LAKE INDEXER bad_kafka
				SOURCE KAFKA (brokers = 'k:9092', topic = 't', group_id = 'g', sasl_password = 'plaintext-password')
				READ FROM S3 (bucket = 'b')
				STORE SIDECARS LOCAL (dir = 'd')`,
			wantSub: "inline secret literal",
		},
		{
			name: "inline sqs secret_access_key rejected",
			sql: `CREATE LAKE INDEXER bad_sqs
				SOURCE SQS (queue_url = 'https://sqs.eu-north-1.amazonaws.com/1/q', secret_access_key = 'wJalrXUtnFEMI')
				READ FROM S3 (bucket = 'b')
				STORE SIDECARS LOCAL (dir = 'd')`,
			wantSub: "inline secret literal",
		},
		{
			name: "inline s3 source secret_access_key rejected even with dollar brace literal",
			sql: `CREATE LAKE INDEXER bad_s3
				SOURCE SQS (queue_url = 'https://sqs.eu-north-1.amazonaws.com/1/q')
				READ FROM S3 (bucket = 'b', secret_access_key = '${AWS_SECRET_ACCESS_KEY}')
				STORE SIDECARS LOCAL (dir = 'd')`,
			wantSub: "inline secret literal",
		},
		{
			name: "inline sidecar s3 session_token rejected",
			sql: `CREATE LAKE INDEXER bad_sidecar
				SOURCE SQS (queue_url = 'https://sqs.eu-north-1.amazonaws.com/1/q')
				READ FROM S3 (bucket = 'b')
				STORE SIDECARS S3 (bucket = 'idx', session_token = 'tok')`,
			wantSub: "inline secret literal",
		},
		{
			name:    "inline secret in ALTER rejected",
			sql:     `ALTER LAKE INDEXER otel_kafka SET sasl_password = 'leak'`,
			wantSub: "inline secret literal",
		},
		{
			name: "file uri in STORE SIDECARS LOCAL rejected",
			sql: `CREATE LAKE INDEXER bad_local
				SOURCE SQS (queue_url = 'https://sqs.eu-north-1.amazonaws.com/1/q')
				READ FROM S3 (bucket = 'b')
				STORE SIDECARS LOCAL (dir = 'file:///var/lib/lynxdb/idx')`,
			wantSub: "file://",
		},
		{
			name: "invalid vblock_rows rejected",
			sql: `CREATE LAKE INDEXER bad_vblock
				SOURCE SQS (queue_url = 'https://sqs.eu-north-1.amazonaws.com/1/q')
				READ FROM S3 (bucket = 'b')
				STORE SIDECARS LOCAL (dir = 'd')
				SETTINGS (vblock_rows = 128)`,
			wantSub: "vblock_rows",
		},
		{
			name: "or replace with if not exists conflict",
			sql: `CREATE OR REPLACE LAKE INDEXER IF NOT EXISTS bad_both
				SOURCE SQS (queue_url = 'https://sqs.eu-north-1.amazonaws.com/1/q')
				READ FROM S3 (bucket = 'b')
				STORE SIDECARS LOCAL (dir = 'd')`,
			wantSub: "OR REPLACE and IF NOT EXISTS",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.sql)
			if err == nil {
				t.Fatalf("expected compile error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}
