---
title: Event-Driven Lake Indexing
sidebar_label: Event-Driven Lake Indexing
description: Set up continuous Parquet and Iceberg sidecar indexing from Amazon SQS (EventBridge or S3 Notifications) and Apache Kafka, run zero-loss backfills, and store sidecars on local NVMe or S3.
---

# Event-Driven Lake Indexing

Event-driven Lake Indexer workers subscribe to Amazon SQS queues or Apache Kafka topics and build `.lxidx` (or ![Apache Iceberg](pathname:///img/logos/iceberg-color.svg) Iceberg `.puffin`) sidecars within seconds of new ![Apache Parquet](pathname:///img/logos/parquet-color.svg) Parquet files landing in S3.

## Prerequisites

- ![AWS](pathname:///img/logos/aws-mono.svg) Read-only S3 access (`s3:GetObject`, `s3:ListBucket`) to the source Parquet bucket and prefix.
- Either a local directory on attached NVMe disk (`sidecar_store.type: local`) or write access (`s3:GetObject`, `s3:PutObject`, `s3:ListBucket`) to a dedicated shadow S3 bucket/prefix (`sidecar_store.type: s3`).
- An Amazon SQS standard queue (with an optional SQS Redrive Policy DLQ) or an Apache Kafka topic (`0.11+` RecordBatch v2).

## Option 1: AWS S3 to EventBridge to SQS

Routing S3 object-creation events through Amazon EventBridge lets AWS filter for `.parquet` suffixes before enqueueing messages to SQS.

### 1. Enable EventBridge on the source S3 bucket

In the S3 console, open the source bucket, select **Properties**, and under
**Event notifications** enable **Amazon EventBridge**. See the [AWS instructions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/enable-event-notifications-eventbridge.html).
Allow about five minutes for the change to take effect.

If you prefer the AWS CLI, read and save the current configuration first, then
add EventBridge without dropping any existing destinations (`jq` is required):

```bash
aws s3api get-bucket-notification-configuration \
  --bucket my-lake > notifications-before.json
jq '.EventBridgeConfiguration = {}' notifications-before.json > notifications-with-eventbridge.json
```

Review `notifications-with-eventbridge.json` before applying it. It must still
contain any existing SQS, SNS, and Lambda notification configurations. Re-read
and merge the current configuration if it has changed since you saved it.
Then apply the reviewed configuration:

```bash
aws s3api put-bucket-notification-configuration \
  --bucket my-lake \
  --notification-configuration file://notifications-with-eventbridge.json
```

:::warning Existing bucket notifications
The [S3 API replaces the entire notification configuration](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketNotificationConfiguration.html).
Sending only `EventBridgeConfiguration` to an existing bucket can remove other
notification destinations. Coordinate with anyone else managing the bucket; if
it is managed by Terraform or CloudFormation, make the change there instead.
:::

### 2. Create the EventBridge rule targeting SQS

Set the SQS queue `VisibilityTimeout` to at least `300` seconds and attach an SQS Redrive Policy (`maxReceiveCount: 3`) pointing to a dead-letter queue. Match only `.parquet` creations under your prefix:

```json
{
  "source": ["aws.s3"],
  "detail-type": ["Object Created"],
  "detail": {
    "bucket": { "name": ["my-lake"] },
    "object": {
      "key": [{ "wildcard": "otel/*.parquet" }]
    }
  }
}
```

Use a single [EventBridge wildcard](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-create-pattern-operators.html)
so both the prefix and suffix are required. Separate prefix and suffix entries
in the same array match either condition, not both. For example,
`otel/day/part.parquet` matches, but `otel/day/part.json` and
`other/day/part.parquet` do not.

:::note Direct S3 Event Notifications
LynxDB also decodes direct S3-to-SQS `Records[]` envelopes (including SNS-wrapped S3 notifications and URL-encoded object keys such as `dt%3D2026-12-24/part.parquet`) automatically when `format` is `auto` or `aws_s3_notification`. Multi-record envelopes are deleted from SQS only after every record in the message settles, and `s3:TestEvent` probes are acknowledged and ignored automatically.
:::

### 3. Configure the SQS worker in `lynxdb.yaml`

```yaml
lake:
  max_total_memory: "4gb"
  shutdown_timeout: "30s"

  credentials:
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
        ack_mode: "manifest"
        manifest_flush_every: 64
        manifest_flush_interval: "10s"
```

While a large Parquet file is being indexed, the worker automatically extends its SQS visibility lease every `heartbeat_interval` (default `visibility_timeout / 2`) up to `max_lease_duration` so SQS does not redeliver the message mid-build. On nodes running with IAM Roles for Service Accounts (IRSA) or EC2 instance profiles, omit `credentials` to use the standard AWS credential chain.

## Option 2: Apache Kafka (`lynxdb_v1`)

Flink, Spark, Kafka Connect sinks, or Iceberg commit hooks can publish canonical `lynxdb_v1` JSON events to a Kafka topic whenever new Parquet data files commit.

### 1. Produce `lynxdb_v1` messages

```json
{
  "schema": "lynxdb.lake.object.v1",
  "event": "object_created",
  "source_uri": "s3://my-lake/iceberg/data/dt=2026-12-24/part-0001.parquet",
  "size": 134217728,
  "etag": "d41d8cd98f00b204e9800998ecf8427e-16",
  "iceberg": {
    "snapshot_id": 74129384712,
    "sequence_number": 42,
    "schema_id": 1,
    "field_ids": {
      "timestamp": 1,
      "service": 2,
      "body": 3
    }
  }
}
```

If the producer omits `size` or `etag`, LynxDB resolves them with a single `Head` request before indexing. Events for non-`.parquet` keys, base filenames starting with `_` or `.`, zero-byte files, keys outside `source.prefix`, or `object_removed` notifications are filtered out and counted under `lynxdb_lake_indexer_events_total{outcome="ignored"}`.

### 2. Configure TLS, SASL, DLQ, and S3 Puffin storage

```yaml
lake:
  credentials:
    prod_kafka:
      sasl_mechanism: "SCRAM-SHA-256"
      sasl_username: "${KAFKA_USER}"
      sasl_password: "${KAFKA_PASSWORD}"
      tls_enabled: true
      tls_ca_file: "/etc/lynxdb/certs/kafka-ca.pem"

  indexers:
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
      options:
        workers: 16
        max_memory: "2gb"
        puffin: true
        ack_mode: "manifest"
        manifest_flush_every: 128
        manifest_flush_interval: "5s"
```

### How Kafka Backpressure, Rebalances, and DLQ Work

- **Manual contiguous watermark commits**: Auto-commit is always disabled. Because files within a partition build concurrently, LynxDB tracks per-partition completion bitsets and commits only `highest_contiguous_acked_offset + 1`. A small fast file never advances the committed offset past an earlier large file still building.
- **Heartbeat-safe backpressure**: When in-flight tasks reach `workers * 2` or S3 enters `degraded` recovery, the consumer pauses partition fetches while continuing zero-record heartbeat polls so the group never exceeds session timeouts or triggers rebalance storms.
- **Clean `OnPartitionsRevoked` handoff**: During a consumer-group rebalance, the worker drains or cancels tasks for revoked partitions, flushes `CURRENT`, and commits contiguous offsets before yielding ownership.
- **Dead-letter forwarding**: Corrupt Parquet files exceeding `max_delivery_attempts` are produced to `dlq_topic` with headers `x-lynxdb-error`, `x-lynxdb-indexer`, `x-lynxdb-attempts`, and `x-lynxdb-source-uri`, allowing the partition offset to advance cleanly.

## Initial Backfill Without Losing Live Events

To index an existing multi-terabyte bucket while live writers are active without missing a single object:

1. **Enable event delivery and start the LynxDB worker first** so new object notifications queue in SQS or Kafka (or are indexed live).
2. **Trigger a prefix backfill** via REST, SQL, or CLI:

```bash
# Trigger backfill on a registered server worker via REST
curl -X POST http://localhost:3100/api/v1/lake/indexers/iceberg-kafka-s3/backfill \
  -H "Authorization: Bearer $LYNXDB_TOKEN"

# Or via SQL
lynxdb sql "SYSTEM BACKFILL LAKE INDEXER iceberg-kafka-s3"

# Or run a standalone one-shot CLI pass against the same index destination
lynxdb index-lake s3://my-lake/iceberg/data/ --index-prefix s3://my-indexes/iceberg/ --puffin
```

Any overlap between the backfill scan and queued live events deduplicates lock-free: objects already in `CURRENT` count as `skipped`, and simultaneous builds of the same `(URI, Size, ETag)` resolve via `If-None-Match: *` (`raced_412`).

## Managing Dynamic Workers at Runtime via SQL

Dynamic workers (`origin: "dynamic"`) can be created, altered, paused, flushed, and dropped without editing `lynxdb.yaml` or restarting the server. Dynamic definitions persist in `<data_dir>/lake_indexers.json`.

To prevent credentials from leaking into query history or audit logs, SQL DDL rejects inline secret literals (`secret_access_key`, `sasl_password`, `session_token`, `tls_key_pem`). Reference named profiles from `lake.credentials` (`credentials = 'prod_kafka'`) or environment variables (`env('VAR_NAME')`):

```sql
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
    ack_mode = 'manifest'
);
```

Inspect lag, manifest epochs, and recent DLQ errors in SQL:

```sql
SELECT name, queue_type, state, in_flight, total_lag, files_indexed, files_dlq, manifest_epoch
FROM system.lake_indexers
WHERE state != 'running' OR total_lag > 100;

SELECT indexer, partition, committed_offset, high_watermark, lag
FROM system.lake_indexer_offsets
WHERE indexer = 'otel_kafka';

SELECT ts, indexer, source_uri, attempts, action, error
FROM system.lake_indexer_errors
ORDER BY ts DESC
LIMIT 20;
```

## Horizontal Scaling and Local NVMe Queries

- **Shared S3 sidecars**: Run multiple LynxDB instances configured with the same SQS `queue_url` or Kafka `group_id` and the same S3 `sidecar_store`. SQS distributes messages and Kafka assigns partitions automatically across nodes, while `PutIfNoneMatch` and `PutIfMatch` coordinate `CURRENT` updates on S3 with zero external coordination service.
- **Local NVMe sidecars**: When `sidecar_store.type` is `local`, sidecars live on the host filesystem (defaulting to `<data_dir>/lake_indexes/<name>`). Queries executed on that node (or via `lynxdb query --lake s3://my-lake/otel/ --index-dir /var/lib/lynxdb/lake-indexes/otel ...`) open `.lxidx` files directly via `mmap` with zero network `GET` requests for sidecars.

## Related

- [Lake Indexer Architecture](../architecture/lake-indexer.md)
- [Lake Indexer Configuration](../configuration/lake.md)
- [Lake Indexer REST & SQL API](../api/lake.md)
- [`lynxdb index-lake` CLI Reference](../cli/index-lake.md)
