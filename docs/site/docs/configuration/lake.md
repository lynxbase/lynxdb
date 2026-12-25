---
title: Lake Indexer Settings
sidebar_label: Lake Indexer
description: Reference for the top-level lake configuration section, named credential profiles, SQS and Kafka worker settings, local vs S3 sidecar stores, and Prometheus metrics.
---

# Lake Indexer Settings

The top-level `lake` section in `lynxdb.yaml` configures global memory and shutdown bounds for managed Lake Indexer workers, named credential profiles (`lake.credentials`), and declarative `origin: "config"` workers (`lake.indexers`).

Every secret field (`secret_access_key`, `session_token`, `sasl_password`, `tls_key_pem`) supports `${ENV_VAR}` expansion at runtime and is masked as `****` in `lynxdb config`, `GET /api/v1/config`, `GET /api/v1/lake/indexers/*`, `system.settings`, and `SHOW CREATE LAKE INDEXER`.

## Global Settings

| Key | Env var | Default | Reloadable | Description |
|-----|---------|---------|------------|-------------|
| `lake.max_total_memory` | `LYNXDB_LAKE_MAX_TOTAL_MEMORY` | `4gb` | Yes | Aggregate memory cap across all running Lake Indexer workers on the server (`0` = unlimited beyond per-worker budgets). |
| `lake.shutdown_timeout` | `LYNXDB_LAKE_SHUTDOWN_TIMEOUT` | `30s` | Yes | Maximum time on `SIGTERM` or worker stop to drain in-flight Parquet tasks, flush `CURRENT`, and commit queue acks/offsets. |

## Named Credential Profiles (`lake.credentials.<profile>`)

Credential profiles let YAML workers, REST requests, and SQL `CREATE LAKE INDEXER` statements (`credentials = '<profile>'`) share S3, SQS, and Kafka credentials without repeating or exposing secrets in SQL text.

| Key | Default | Description |
|-----|---------|-------------|
| `region` | empty | Default AWS region for S3 or SQS clients referencing this profile. |
| `endpoint` | empty | Optional custom S3 or SQS endpoint URL (MinIO, Cloudflare R2, LocalStack). |
| `access_key_id` | empty | AWS access key ID (supports `${ENV_VAR}`). Omit to use the default AWS credential chain / IRSA. |
| `secret_access_key` | empty | AWS secret access key (supports `${ENV_VAR}`; redacted as `****`). |
| `session_token` | empty | Optional AWS STS session token (supports `${ENV_VAR}`; redacted as `****`). |
| `anonymous` | `false` | Send unsigned S3/SQS requests. |
| `sasl_mechanism` | empty | Kafka SASL mechanism: `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512`. |
| `sasl_username` | empty | Kafka SASL username (supports `${ENV_VAR}`). |
| `sasl_password` | empty | Kafka SASL password (supports `${ENV_VAR}`; redacted as `****`). |
| `tls_enabled` | `false` | Enable TLS on Kafka broker connections (implicitly enabled when TLS certificate fields are set). |
| `tls_ca_file` | empty | PEM CA bundle path for verifying Kafka broker certificates. |
| `tls_cert_file` | empty | Client TLS certificate file path for mTLS with Kafka. |
| `tls_key_file` | empty | Client TLS private key file path for mTLS with Kafka. |
| `tls_key_pem` | empty | Inline PEM private key or `${ENV_VAR}` (redacted as `****`). |
| `tls_insecure_skip_verify` | `false` | Skip server certificate verification on Kafka TLS connections. |

## Worker Definitions (`lake.indexers[]`)

Workers declared in `lynxdb.yaml` appear with `origin: "config"` and are read-only with respect to `PUT` / `DELETE` / `ALTER` / `DROP` (though operators can still `pause`, `resume`, `flush`, and `backfill` them at runtime).

| Key | Default | Description |
|-----|---------|-------------|
| `name` | required | Unique worker identifier matching `[A-Za-z0-9][A-Za-z0-9_-]*` (max 128 chars). |
| `enabled` | `true` | Start the worker automatically when the server opens. |
| `queue.type` | required | Event queue transport: `sqs` or `kafka`. |

### SQS Queue (`queue.sqs`)

| Key | Default | Description |
|-----|---------|-------------|
| `queue_url` | required | Full HTTP or HTTPS URL of the Amazon SQS queue. |
| `region` | inherited | AWS region (falls back to the referenced `credentials` profile or `AWS_REGION`). |
| `endpoint` | empty | Custom SQS endpoint URL. |
| `credentials` | empty | Name of a profile under `lake.credentials`. |
| `format` | `auto` | Payload decoder: `auto`, `aws_eventbridge`, `aws_s3_notification`, or `lynxdb_v1`. |
| `wait_time` | `20s` | SQS long-poll `WaitTimeSeconds` (`1s`..`20s`). |
| `visibility_timeout` | `300s` | Per-receive SQS visibility timeout (`1s`..`12h`). |
| `heartbeat_interval` | `visibility_timeout / 2` | Background `ChangeMessageVisibility` renewal period (`< visibility_timeout`). |
| `max_lease_duration` | `30m` | Maximum cumulative visibility extension per in-flight message (`>= visibility_timeout`). |
| `max_delivery_attempts` | `3` | Delivery attempt threshold before leaving a poison-pill message for SQS Redrive Policy DLQ routing. |
| `access_key_id`, `secret_access_key`, `session_token`, `anonymous` | inherited | Optional per-queue override of `credentials`. |

### Kafka Queue (`queue.kafka`)

| Key | Default | Description |
|-----|---------|-------------|
| `brokers` | required | Non-empty list of `host:port` bootstrap brokers. |
| `topic` | required | Kafka topic delivering Parquet object notifications. |
| `group_id` | required | Consumer group ID for partition assignment and manual offset commits. |
| `format` | `lynxdb_v1` | Payload decoder: `lynxdb_v1`, `auto`, `aws_eventbridge`, or `aws_s3_notification`. |
| `start_offset` | `latest` | Initial position when the consumer group has no committed offset (`latest` or `earliest`). |
| `dlq_topic` | empty | Optional Kafka topic receiving poison-pill messages with `x-lynxdb-*` diagnostic headers after `max_delivery_attempts`. |
| `max_delivery_attempts` | `3` | Maximum attempts before routing a terminal failure to `dlq_topic`. |
| `credentials` | empty | Name of a profile under `lake.credentials`. |
| `sasl_mechanism`, `sasl_username`, `sasl_password`, `tls_*` | inherited | Optional per-queue SASL/TLS settings overriding `credentials`. |

### Source Bucket (`source`)

| Key | Default | Description |
|-----|---------|-------------|
| `bucket` | required | Read-only source S3 bucket name (bare bucket name, not an `s3://` URI). |
| `prefix` | `""` | Key prefix filter within `bucket` (for example `otel/`). Events outside `prefix` are ignored. |
| `region`, `endpoint`, `force_path_style`, `anonymous` | inherited | S3 connection parameters (fall back to `credentials` or `storage.s3`). |
| `credentials` | empty | Name of a profile under `lake.credentials`. |

### Sidecar Destination (`sidecar_store`)

| Key | Default | Description |
|-----|---------|-------------|
| `type` | required | `local` (attached disk / NVMe) or `s3` (remote S3 shadow prefix). |
| `local.dir` | `<data_dir>/lake_indexes/<name>` | Local directory for `.lxidx` sidecars and `CURRENT`. Relative paths resolve under `<data_dir>/lake_indexes/`. `file://` URIs are rejected. |
| `s3.bucket` | required when `type: s3` | Destination S3 bucket for sidecars and `LXSM v1` manifests. |
| `s3.prefix` | `""` | Shadow prefix inside `s3.bucket` (for example `iceberg/`). |
| `s3.region`, `s3.endpoint`, `s3.force_path_style`, `s3.anonymous`, `s3.credentials` | inherited | Destination S3 connection parameters. |

### Indexing and Durability Options (`options`)

| Key | Default | Description |
|-----|---------|-------------|
| `workers` | `GOMAXPROCS` (capped at 16) | Concurrent Parquet file indexing workers (`max_inflight = workers * 2`). |
| `max_memory` | `2gb` | Per-indexer byte budget across active `BuildSidecar` passes. |
| `max_overhead` | `0.055` | Maximum sidecar size ratio relative to source Parquet bytes (`(0, 1]`). |
| `vblock_rows` | `16384` | Virtual block row granularity (`4096`..`65536`). |
| `puffin` | `false` | Emit Apache Iceberg Puffin (`PFA1`, `.puffin`) containers instead of raw `.lxidx`. |
| `binary_as_string` | `false` | Index unannotated Parquet `BYTE_ARRAY` columns as UTF-8 text. |
| `time_fields` | storage defaults | Candidate Parquet timestamp column names. |
| `ack_mode` | `manifest` | `manifest` (strict durability: ack after `CURRENT` flush) or `sidecar` (low latency: ack after `PutSidecar`). |
| `manifest_flush_every` | `64` | Pending sidecar count that triggers an immediate `CURRENT` manifest compaction. |
| `manifest_flush_interval` | `10s` | Maximum time buffered sidecars wait before a timer-driven `CURRENT` flush. |
| `stale_source_retries` | `2` | Retries when a source Parquet file is overwritten mid-read (`412` on `If-Match`). |

## Prometheus Metrics

Managed workers export per-indexer series on `GET /metrics` alongside the global `lynxdb_lake_index_*` counters:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `lynxdb_lake_indexer_state` | Gauge | `indexer`, `state` | `1` for the worker's active lifecycle state (`starting`, `running`, `degraded`, `recovering`, `paused`, `stopping`, `stopped`), `0` for all other states. |
| `lynxdb_lake_indexer_inflight` | Gauge | `indexer` | Parquet files currently being indexed by the worker. |
| `lynxdb_lake_indexer_lag` | Gauge | `indexer`, `partition` | Uncommitted record lag per Kafka partition (or `partition="queue"` approximate visible depth for SQS). |
| `lynxdb_lake_indexer_events_total` | Counter | `indexer`, `outcome` | Cumulative processed events by outcome: `indexed`, `skipped`, `raced_412`, `ignored`, `missing`, `dlq`, `error`. |
| `lynxdb_lake_indexer_manifest_flush_seconds` | Histogram | `indexer` | Latency distribution of `LXSM v1` manifest compactions (`CURRENT` CAS updates). |
| `lynxdb_lake_indexer_manifest_epoch` | Gauge | `indexer` | Latest published `LXSM v1` manifest epoch for the worker. |

## Complete YAML Example

```yaml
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
          credentials: "prod_s3"
      source:
        bucket: "my-lake"
        prefix: "otel/"
        credentials: "prod_s3"
      sidecar_store:
        type: "local"
        local:
          dir: "otel"
      options:
        workers: 8
        max_memory: "2gb"
        ack_mode: "manifest"
```

## Related

- [Event-Driven Lake Indexing Guide](../guides/lake-event-driven.md)
- [Lake Indexer Architecture](../architecture/lake-indexer.md)
- [Lake Indexer REST & SQL API](../api/lake.md)
- [Environment Variables](./environment-variables.md)
