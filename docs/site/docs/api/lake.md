---
sidebar_position: 8
title: Lake Indexer REST and SQL API
sidebar_label: Lake Indexer
description: HTTP endpoints (/api/v1/lake/index and /api/v1/lake/indexers/*), SQL DDL and lifecycle commands, and system.lake_indexer* introspection tables.
---

# Lake Indexer API

LynxDB exposes a unified control plane for one-shot Parquet/Iceberg indexing jobs and continuous SQS/Kafka Lake Indexer workers across both REST (`/api/v1/lake/*`) and SQL (`/api/v1/sql`, `/api/v1/query`, `/ch`). Both surfaces delegate to the server's `LakeIndexerManager`.

## Authentication Scopes

| Operation | Required scope |
|-----------|----------------|
| `GET /api/v1/lake/indexers`, `GET /api/v1/lake/indexers/{name}` | `query` or `admin` |
| `SHOW LAKE INDEXERS`, `SHOW CREATE LAKE INDEXER`, `SELECT ... FROM system.lake_indexer*` | `query` or `admin` |
| `POST /api/v1/lake/index` (`index_prefix` or relative `index_dir`) | `ingest` or `admin` |
| `POST /api/v1/lake/index` (absolute `index_dir`) | `admin` |
| `PUT` / `DELETE /api/v1/lake/indexers/{name}`, `POST .../pause`, `resume`, `flush`, `backfill` | `admin` |
| `CREATE`, `ALTER`, `DROP`, `SYSTEM PAUSE\|RESUME\|FLUSH\|BACKFILL LAKE INDEXER` | `admin` |

## One-Shot Indexing: `POST /api/v1/lake/index`

Submits an asynchronous prefix-scan indexing job and returns `202 Accepted` with a job ID pollable via [`GET /api/v1/query/jobs/{id}`](./query.md#get-queryjobsid). Specify **either** `index_prefix` (`s3://bucket/prefix/`) **or** `index_dir` (local directory path, never a `file://` URI).

```bash
curl -X POST http://localhost:3100/api/v1/lake/index \
  -H "Content-Type: application/json" \
  -d '{
    "source_uri": "s3://my-lake/otel/",
    "index_dir": "otel",
    "workers": 8,
    "max_memory": "2gb",
    "max_overhead": 0.055,
    "vblock_rows": 16384,
    "puffin": false
  }'
```

```json
{
  "data": {
    "type": "lake_index_job",
    "job_id": "lkj_8a91c02be41f",
    "status": "running",
    "query": "index-lake s3://my-lake/otel/",
    "source_uri": "s3://my-lake/otel/",
    "index_dir": "otel",
    "created_at": "2026-12-24T19:00:00Z"
  },
  "meta": {
    "query_id": "lkj_8a91c02be41f"
  }
}
```

Relative `index_dir` values resolve safely under `<data_dir>/lake_indexes/<index_dir>`.

## Managed Workers: `/api/v1/lake/indexers`

### `GET /api/v1/lake/indexers`

Lists all registered YAML (`origin: "config"`) and runtime (`origin: "dynamic"`) workers with secrets masked as `****`.

```bash
curl -s http://localhost:3100/api/v1/lake/indexers
```

### `GET /api/v1/lake/indexers/{name}`

Returns full configuration and live runtime telemetry for one worker, including per-partition Kafka watermarks (or SQS queue depth) and the bounded ring buffer of recent indexing/DLQ errors:

```json
{
  "data": {
    "name": "iceberg-kafka-s3",
    "origin": "config",
    "enabled": true,
    "state": "running",
    "queue": {
      "type": "kafka",
      "brokers": ["kafka-1.internal:9092", "kafka-2.internal:9092"],
      "topic": "lake.parquet.created",
      "group_id": "lynxdb-lake-indexer-iceberg",
      "format": "lynxdb_v1",
      "dlq_topic": "lake.parquet.dlq",
      "sasl_username": "lynx",
      "sasl_password": "****"
    },
    "source": {
      "bucket": "my-lake",
      "prefix": "iceberg/data/",
      "region": "eu-north-1"
    },
    "sidecar_store": {
      "type": "s3",
      "bucket": "my-indexes",
      "prefix": "iceberg/"
    },
    "options": {
      "workers": 16,
      "max_memory": "2gb",
      "puffin": true,
      "ack_mode": "manifest",
      "manifest_flush_every": 128,
      "manifest_flush_interval": "5s"
    },
    "runtime": {
      "started_at": "2026-12-24T19:00:00Z",
      "in_flight": 4,
      "pending_manifest_entries": 19,
      "manifest_epoch": 482,
      "last_manifest_flush_at": "2026-12-24T20:14:55Z",
      "files_indexed": 18420,
      "files_skipped_existing": 910,
      "files_raced_412": 12,
      "files_failed": 3,
      "files_dlq": 2,
      "total_lag": 47,
      "partitions": [
        { "partition": 0, "committed_offset": 10420, "high_watermark": 10445, "lag": 25 },
        { "partition": 1, "committed_offset": 9810, "high_watermark": 9832, "lag": 22 }
      ],
      "recent_errors": [
        {
          "ts": "2026-12-24T20:11:03Z",
          "source_uri": "s3://my-lake/iceberg/data/corrupt.parquet",
          "attempts": 3,
          "action": "sent_to_dlq",
          "error": "corrupt parquet page: crc32 mismatch at offset 4194304"
        }
      ]
    }
  }
}
```

### `PUT /api/v1/lake/indexers/{name}`

Creates (`201 Created`) or updates (`200 OK`) a dynamic worker, persists `<data_dir>/lake_indexers.json`, and starts or restarts the worker. Attempting to overwrite a YAML-defined worker (`origin: "config"`) returns `409 CONFLICT`.

```bash
curl -X PUT http://localhost:3100/api/v1/lake/indexers/otel-sqs-local \
  -H "Authorization: Bearer $LYNXDB_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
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
      "dir": "otel"
    },
    "options": {
      "workers": 8,
      "max_memory": "2gb",
      "ack_mode": "manifest"
    }
  }'
```

### `DELETE /api/v1/lake/indexers/{name}`

Drains in-flight work, flushes `CURRENT`, commits completed offsets/acks, and removes a dynamic worker (`200 OK`). Returns `409 CONFLICT` for `origin: "config"` workers and `404 NOT_FOUND` for unknown names.

### Lifecycle Actions

- `POST /api/v1/lake/indexers/{name}/pause` — pauses queue intake while preserving group heartbeats.
- `POST /api/v1/lake/indexers/{name}/resume` — resumes consumption from `paused` state.
- `POST /api/v1/lake/indexers/{name}/flush` — synchronously flushes pending sidecar entries into `CURRENT`.
- `POST /api/v1/lake/indexers/{name}/backfill` — scans `source.bucket`/`source.prefix` and indexes any unindexed Parquet files into the worker's `ShadowPrefixRegistry`.

## SQL DDL, Lifecycle, and Introspection

All SQL commands below run over `POST /api/v1/sql`, `POST /api/v1/query` (`lang: "auto"` or `"sql"`), `POST /api/v1/query/stream`, `/ch` (ClickHouse HTTP), and `lynxdb sql`.

### Secret Handling in SQL

SQL statements **never** accept inline secret string literals (`secret_access_key`, `session_token`, `sasl_password`, `tls_key_pem`). Supplying a literal string fails at compile time with `400 SEMANTIC_ERROR`. Always reference a named profile from `lake.credentials` (`credentials = 'prod_s3'`) or an environment variable via `env('VAR_NAME')`.

### DDL and `SYSTEM` Statements

```sql
CREATE [OR REPLACE] LAKE INDEXER [IF NOT EXISTS] billing_sqs
SOURCE SQS (
    queue_url = 'https://sqs.eu-north-1.amazonaws.com/123456789012/lake-events',
    region = 'eu-north-1',
    format = 'aws_eventbridge',
    visibility_timeout = '300s',
    credentials = 'prod_s3'
)
READ FROM S3 (
    bucket = 'my-lake',
    prefix = 'billing/'
)
STORE SIDECARS S3 (
    bucket = 'my-indexes',
    prefix = 'billing/'
)
SETTINGS (
    workers = 8,
    max_memory = '2gb',
    ack_mode = 'manifest'
);

ALTER LAKE INDEXER billing_sqs SET workers = 16, max_memory = '4gb';

SYSTEM PAUSE LAKE INDEXER billing_sqs;
SYSTEM RESUME LAKE INDEXER billing_sqs;
SYSTEM FLUSH LAKE INDEXER billing_sqs;
SYSTEM BACKFILL LAKE INDEXER billing_sqs;

DROP LAKE INDEXER [IF EXISTS] billing_sqs;

SHOW LAKE INDEXERS [LIKE 'billing_%'];
SHOW CREATE LAKE INDEXER billing_sqs;
```

### Virtual System Tables

| Table | Columns | Description |
|-------|---------|-------------|
| `system.lake_indexers` | `name`, `origin`, `enabled`, `state`, `queue_type`, `source_bucket`, `source_prefix`, `sidecar_store_type`, `sidecar_location`, `ack_mode`, `workers`, `in_flight`, `pending_manifest_entries`, `manifest_epoch`, `total_lag`, `files_indexed`, `files_skipped_existing`, `files_raced_412`, `files_ignored`, `files_missing`, `files_failed`, `files_dlq`, `started_at`, `last_manifest_flush_at` | Live state, lag, and counters for every registered worker. |
| `system.lake_indexer_offsets` | `indexer`, `topic`, `group_id`, `partition`, `committed_offset`, `high_watermark`, `lag` | Per-partition Kafka watermarks and uncommitted lag. |
| `system.lake_indexer_errors` | `ts`, `indexer`, `source_uri`, `attempts`, `action`, `error` | Recent retry and DLQ error ring buffer across workers. |

## Related

- [Event-Driven Lake Indexing Guide](../guides/lake-event-driven.md)
- [Lake Indexer Configuration](../configuration/lake.md)
- [Lake Indexer Architecture](../architecture/lake-indexer.md)
- [`lynxdb index-lake` CLI Reference](../cli/index-lake.md)
