package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLakeConfigYAMLEnvExpansionRedactionAndValidation(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "lynxdb.yaml")

	t.Setenv("KAFKA_USER", "lynx")
	t.Setenv("KAFKA_PASSWORD", "super-secret-kafka-pass")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")

	yamlBody := `
listen: "127.0.0.1:3100"
data_dir: "` + filepath.ToSlash(tmpDir) + `"

lake:
  max_total_memory: "4gb"
  shutdown_timeout: "30s"

  credentials:
    prod_kafka:
      sasl_mechanism: "SCRAM-SHA-256"
      sasl_username: "${KAFKA_USER}"
      sasl_password: "${KAFKA_PASSWORD}"
      tls_enabled: true
      tls_ca_file: "/etc/lynxdb/certs/kafka-ca.pem"
    prod_s3:
      region: "eu-north-1"
      access_key_id: "${AWS_ACCESS_KEY_ID}"
      secret_access_key: "${AWS_SECRET_ACCESS_KEY}"

  indexers:
    - name: "otel-sqs-local"
      enabled: true
      queue:
        type: "sqs"
        sqs:
          queue_url: "https://sqs.eu-north-1.amazonaws.com/123456789012/lynx-otel-events"
          region: "eu-north-1"
          endpoint: ""
          credentials: "prod_s3"
          format: "auto"
          wait_time: "20s"
          visibility_timeout: "300s"
          heartbeat_interval: "120s"
          max_lease_duration: "30m"
      source:
        bucket: "my-lake"
        prefix: "otel/"
        region: "eu-north-1"
        credentials: "prod_s3"
      sidecar_store:
        type: "local"
        local:
          dir: "/var/lib/lynxdb/lake-indexes/otel"
      options:
        workers: 8
        max_memory: "2gb"
        max_overhead: 0.055
        vblock_rows: 16384
        puffin: false
        binary_as_string: false
        time_fields: ["timestamp", "time_unix_nano"]
        ack_mode: "manifest"
        manifest_flush_every: 64
        manifest_flush_interval: "10s"

    - name: "iceberg-kafka-s3"
      enabled: true
      queue:
        type: "kafka"
        kafka:
          brokers: ["kafka-1.internal:9092", "kafka-2.internal:9092"]
          topic: "lake.parquet.created"
          group_id: "lynxdb-lake-indexer-iceberg"
          format: "lynxdb_v1"
          start_offset: "latest"
          dlq_topic: "lake.parquet.dlq"
          max_delivery_attempts: 3
          credentials: "prod_kafka"
      source:
        bucket: "my-lake"
        prefix: "iceberg/data/"
        region: "eu-north-1"
      sidecar_store:
        type: "s3"
        s3:
          bucket: "my-indexes"
          prefix: "iceberg/"
          region: "eu-north-1"
          endpoint: ""
          force_path_style: false
      options:
        workers: 16
        max_memory: "2gb"
        puffin: true
        ack_mode: "manifest"
        manifest_flush_every: 128
        manifest_flush_interval: "5s"
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, _, _, warnings, err := LoadWithOverrides(cfgPath)
	if err != nil {
		t.Fatalf("LoadWithOverrides: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("unexpected warnings: %v", warnings)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	if cfg.Lake.MaxTotalMemory != 4*GB || cfg.Lake.ShutdownTimeout.Duration() != 30*time.Second {
		t.Fatalf("unexpected lake top-level settings: %+v", cfg.Lake)
	}
	pk := cfg.Lake.Credentials["prod_kafka"]
	if pk.SASLUsername != "lynx" || pk.SASLPassword != "super-secret-kafka-pass" {
		t.Fatalf("env expansion failed on prod_kafka: %+v", pk)
	}
	ps := cfg.Lake.Credentials["prod_s3"]
	if ps.AccessKeyID != "AKIAIOSFODNN7EXAMPLE" || ps.SecretAccessKey != "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY" {
		t.Fatalf("env expansion failed on prod_s3: %+v", ps)
	}

	// Verify Config.Redacted() masks all secrets without mutating original Config.
	redacted := cfg.Redacted()
	if redacted.Lake.Credentials["prod_kafka"].SASLPassword != RedactedSecret {
		t.Fatalf("prod_kafka password not redacted: %q", redacted.Lake.Credentials["prod_kafka"].SASLPassword)
	}
	if redacted.Lake.Credentials["prod_s3"].SecretAccessKey != RedactedSecret {
		t.Fatalf("prod_s3 secret_access_key not redacted: %q", redacted.Lake.Credentials["prod_s3"].SecretAccessKey)
	}
	if cfg.Lake.Credentials["prod_kafka"].SASLPassword != "super-secret-kafka-pass" {
		t.Fatal("Redacted() mutated original Config")
	}

	rawJSON, err := json.Marshal(redacted)
	if err != nil {
		t.Fatalf("json.Marshal(redacted): %v", err)
	}
	if strings.Contains(string(rawJSON), "super-secret-kafka-pass") ||
		strings.Contains(string(rawJSON), "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY") {
		t.Fatalf("redacted JSON leaked secret: %s", string(rawJSON))
	}

	for _, e := range EntriesForRuntime(cfg, cfgPath, nil) {
		if strings.Contains(e.Value, "super-secret-kafka-pass") ||
			strings.Contains(e.Value, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY") {
			t.Fatalf("EntriesForRuntime leaked secret in %+v", e)
		}
	}
}

func TestLakeConfigLocalDirResolutionAndFlatJSON(t *testing.T) {
	t.Parallel()

	// Omitted dir defaults to <data_dir>/lake_indexes/<indexer_name>.
	omitted := LakeSidecarStoreConfig{Type: "local"}
	if got, want := omitted.ResolveLocalDir("/var/lib/lynxdb", "otel_kafka"), filepath.Join("/var/lib/lynxdb", "lake_indexes", "otel_kafka"); got != want {
		t.Fatalf("omitted dir = %q, want %q", got, want)
	}

	// Relative dir resolves under <data_dir>/lake_indexes/<dir>.
	rel := LakeSidecarStoreConfig{Type: "local", Local: &LakeLocalSidecarStoreConfig{Dir: "otel"}}
	if got, want := rel.ResolveLocalDir("/var/lib/lynxdb", "otel_kafka"), filepath.Join("/var/lib/lynxdb", "lake_indexes", "otel"); got != want {
		t.Fatalf("relative dir = %q, want %q", got, want)
	}

	// Absolute dir is preserved directly.
	abs := LakeSidecarStoreConfig{Type: "local", Local: &LakeLocalSidecarStoreConfig{Dir: "/mnt/nvme0/lake/otel"}}
	if got, want := abs.ResolveLocalDir("/var/lib/lynxdb", "otel_kafka"), "/mnt/nvme0/lake/otel"; got != want {
		t.Fatalf("absolute dir = %q, want %q", got, want)
	}

	// Flattened JSON representation unmarshals cleanly for REST PUT payloads.
	flatPayload := `{
		"name": "dyn_kafka",
		"queue": {
			"type": "kafka",
			"brokers": ["127.0.0.1:9092"],
			"topic": "lake.events",
			"group_id": "lynx-grp"
		},
		"source": {
			"bucket": "src-bkt",
			"prefix": "logs/"
		},
		"sidecar_store": {
			"type": "s3",
			"bucket": "idx-bkt",
			"prefix": "idx/"
		}
	}`
	var parsed LakeIndexerConfig
	if err := json.Unmarshal([]byte(flatPayload), &parsed); err != nil {
		t.Fatalf("Unmarshal flat LakeIndexerConfig: %v", err)
	}
	if err := ValidateLakeIndexer("lake.indexers.dyn_kafka", parsed, nil, "/var/lib/lynxdb"); err != nil {
		t.Fatalf("ValidateLakeIndexer flat: %v", err)
	}
	if parsed.Queue.Kafka == nil || parsed.Queue.Kafka.Topic != "lake.events" {
		t.Fatalf("parsed queue = %+v", parsed.Queue)
	}
	if parsed.SidecarStore.S3 == nil || parsed.SidecarStore.S3.Bucket != "idx-bkt" {
		t.Fatalf("parsed sidecar_store = %+v", parsed.SidecarStore)
	}
}

func TestLakeConfigValidationRejectsInvalidConfigs(t *testing.T) {
	t.Parallel()

	base := func() LakeIndexerConfig {
		return LakeIndexerConfig{
			Name: "valid_idx",
			Queue: LakeQueueConfig{
				Type: "sqs",
				SQS: &LakeSQSQueueConfig{
					QueueURL: "https://sqs.eu-north-1.amazonaws.com/123456789012/q",
				},
			},
			Source: LakeSourceConfig{Bucket: "my-lake"},
			SidecarStore: LakeSidecarStoreConfig{
				Type:  "local",
				Local: &LakeLocalSidecarStoreConfig{Dir: "otel"},
			},
		}
	}

	cases := []struct {
		name   string
		mutate func(*LakeIndexerConfig)
		data   string
	}{
		{"bad_name", func(c *LakeIndexerConfig) { c.Name = "bad/name" }, "/data"},
		{"unknown_cred", func(c *LakeIndexerConfig) { c.Source.Credentials = "missing_prof" }, "/data"},
		{"file_uri_rejected", func(c *LakeIndexerConfig) { c.SidecarStore.Local.Dir = "file:///tmp/idx" }, "/data"},
		{"rel_dir_without_datadir", func(c *LakeIndexerConfig) { c.SidecarStore.Local.Dir = "otel" }, ""},
		{"parent_escape_dir", func(c *LakeIndexerConfig) { c.SidecarStore.Local.Dir = "../escape" }, "/data"},
		{"bad_ack_mode", func(c *LakeIndexerConfig) { c.Options.AckMode = "eventual" }, "/data"},
		{"bad_vblock_rows", func(c *LakeIndexerConfig) { c.Options.VBlockRows = 1024 }, "/data"},
		{"bad_sqs_wait", func(c *LakeIndexerConfig) { c.Queue.SQS.WaitTime = Duration(25 * time.Second) }, "/data"},
		{"bad_format", func(c *LakeIndexerConfig) { c.Queue.SQS.Format = "protobuf" }, "/data"},
	}

	for _, tc := range cases {
		idx := base()
		tc.mutate(&idx)
		if err := ValidateLakeIndexer("lake.indexers.test", idx, nil, tc.data); err == nil {
			t.Errorf("case %s: expected validation error, got nil", tc.name)
		}
	}
}
