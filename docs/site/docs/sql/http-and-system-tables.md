---
title: SQL HTTP endpoints, ClickHouse API, and system tables
sidebar_label: HTTP, ClickHouse API, and system tables
description: REST /api/v1/sql, ClickHouse HTTP /ch protocol, all 20 system.* tables, operational SQL statements, and unsupported SQL features.
---

# HTTP, ClickHouse API, and system tables

## REST SQL endpoints

When authentication is enabled, SQL query endpoints require `query` or `admin`
scope.

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/v1/sql` | Execute SQL from JSON body or raw `text/plain` / `application/sql` body |
| `GET` | `/api/v1/sql` | Execute SQL passed in `?q=...` or `?query=...` |
| `POST`, `GET` | `/api/v1/sql/explain` | Compile SQL and return logical/optimized plans (`analyze=true` executes and profiles) |

### Request parameters

Parameters work in the JSON body of `POST /api/v1/sql` or as query-string
parameters on `GET /api/v1/sql` and raw-body `POST /api/v1/sql`:

| Parameter | Type | Description |
| --- | --- | --- |
| `q` / `query` | string | SQL query text (for raw `text/plain` or `application/sql` POST, send SQL in the request body) |
| `format` | string | Output format: `json` (default, standard LynxDB envelope), `ndjson`, `csv`, or `tsv` (row-oriented export after query execution) |
| `from`, `to` | string | Inclusive start and exclusive end time bounds (aliases: `earliest`, `latest`) |
| `limit`, `offset` | integer | Pagination controls (default `limit` from `query.default_result_limit`) |
| `exact_total` | boolean | Count all rows before paging (default `false`) |
| `no_cache` | boolean | Bypass query result cache |
| `timeout` | duration | Execution timeout override (e.g. `10s`, `2m`) |
| `wait` | number | Sync/async wait threshold in seconds for JSON responses (`0` = async job handle) |
| `lang` | string | Override dialect: `sql` (default), `ppl`, or `auto` |
| `restrict` | object / JSON | Row filter and hidden-field policy (same semantics as [`/api/v1/query`](../api/query.md#row-and-field-restrictions)) |

```bash
# JSON body
curl -s http://localhost:3100/api/v1/sql \
  -H 'Content-Type: application/json' \
  -d '{"q": "SELECT service, count(*) AS n FROM main GROUP BY ALL ORDER BY n DESC", "from": "-1h"}'

# Export a SQL result page as NDJSON
curl -s 'http://localhost:3100/api/v1/sql?format=ndjson&from=-1h' \
  -H 'Content-Type: application/sql' \
  --data-binary "SELECT service, count(*) AS n FROM main GROUP BY ALL"

# Explain with execution profile
curl -s 'http://localhost:3100/api/v1/sql/explain?analyze=true' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT count(*) FROM main WHERE status >= 500"
```

### Incremental results versus row-oriented exports

`/api/v1/sql?format=ndjson` (or `csv` / `tsv`) executes the query, then
writes the requested result page directly from the columnar result. The
request pagination parameters `limit` and `offset` still apply. NDJSON on
this endpoint contains data rows only, without a final metadata record.

To receive rows as the query produces batches, use `POST /api/v1/query/stream`
with `lang: "sql"` instead. For example, on a server with access logs in
`main`:

```bash
curl -fsSN http://localhost:3100/api/v1/query/stream \
  -H 'Content-Type: application/json' \
  -d '{"lang":"sql","q":"SELECT host, status FROM main WHERE status >= 500 LIMIT 100","format":"ndjson"}'
```

A scan with a filter and projection can deliver rows before the scan finishes.
The stream does not send provisional aggregate values: a query with `GROUP BY`
or a blocking sort or join emits rows only when the corresponding blocking
stage finishes. Use SQL `LIMIT` to bound the output rather than the HTTP
`limit` parameter; the stream route rejects pagination parameters.

Read NDJSON one line at a time (an HTTP chunk is not necessarily a row).
A successful stream ends with a `__meta` object; the terminal record is not a
data row. Check it for errors before treating the received data as complete.
See [query streaming](../api/query.md#post-querystream) for the full completion,
error and cancellation contract.

## ClickHouse HTTP protocol (`/ch`)

LynxDB exposes a ClickHouse-compatible HTTP interface at `/ch` (and `/ch/ping`,
which returns `Ok.`) so ClickHouse clients, BI connectors, and curl scripts can
run SQL queries directly.

### Authentication

Credentials are checked in this order:

1. `Authorization: Bearer <api-key>`
2. `Authorization: Basic <base64(user:api-key)>` (password carries the API key)
3. `X-ClickHouse-Key: <api-key>`
4. URL parameter `?password=<api-key>`

### Output formats

Select a format with a trailing `FORMAT <Name>` clause in the query,
`?default_format=<Name>`, or the `X-ClickHouse-Format` header. Default is
`TabSeparated` (`TSV`).

| Format | Aliases | Content-Type |
| --- | --- | --- |
| `TabSeparated` | `TSV` | `text/tab-separated-values; charset=UTF-8` |
| `TabSeparatedWithNames` | `TSVWithNames` | `text/tab-separated-values; charset=UTF-8` |
| `CSV` | | `text/csv; charset=UTF-8` |
| `CSVWithNames` | | `text/csv; charset=UTF-8` |
| `JSONEachRow` | `ndjson` | `application/x-ndjson; charset=UTF-8` |
| `JSONCompact` | | `application/json; charset=UTF-8` |
| `JSON` | | `application/json; charset=UTF-8` |

### Query settings and headers

- **Query parameters**: `query` (combined with POST body if both are given),
  `max_execution_time` (seconds), `max_memory_usage` (bytes), `query_id`,
  `default_format`, and `restrict`.
- **Response headers**: `X-ClickHouse-Query-Id`, `X-Query-ID`,
  `X-ClickHouse-Format`, `X-ClickHouse-Summary` (JSON `read_rows`,
  `read_bytes`, `result_rows`, `elapsed_ns`), and `X-ClickHouse-Exception-Code`
  on errors (`Code: <N>. DB::Exception: ...`).
- **`SHOW TABLES [LIKE '...']`**: intercepted directly by `/ch` and returns a
  single `name` column of visible tables. On `/api/v1/sql`, query
  `system.tables` instead.

```bash
curl -s 'http://localhost:3100/ch?max_execution_time=30' \
  -H "X-ClickHouse-Key: $LYNXDB_TOKEN" \
  --data-binary "SELECT host, count(*) AS errors FROM main WHERE status >= 500 GROUP BY host FORMAT JSONEachRow"
```

## System tables (`system.*`)

LynxDB exposes 20 built-in `system.*` tables that can be queried from both SQL
and PPL for storage, runtime, telemetry, and lake-indexer introspection:

### Storage metadata

| Table | Description |
| --- | --- |
| `system.tables` | Active indexes, storage mode (`local`, `hybrid`, `s3_primary`), row/byte totals, parts, retention, sort key, and filter settings |
| `system.columns` | Per-table column types, nullability, compressed/uncompressed bytes, dictionary, word index, and n-gram status |
| `system.parts` | Active LXPT parts by table, partition, and tier (`local`, `cold_local`, `s3`) |

### Runtime and introspection

| Table | Description |
| --- | --- |
| `system.processes` | Currently executing queries |
| `system.memory` | Memory pool usage and limits |
| `system.caches` | L1 RAM and L2 NVMe cache statistics |
| `system.disks` | Storage disks and free/used capacity |
| `system.settings` | Active server configuration settings |
| `system.metrics` | Point-in-time server metrics |
| `system.functions` | Registered SQL scalar, aggregate, window, and table functions |
| `system.build_info` | LynxDB version, commit, and build metadata |
| `system.system_tables` | Catalog of all `system.*` tables |

### Persisted operational logs

| Table | Description |
| --- | --- |
| `system.query_log` | Completed and failed query history, durations, and scan stats |
| `system.part_log` | Part flush, merge, tiering, and deletion history |
| `system.ingest_log` | Ingestion batch metrics |
| `system.metric_log` | Periodic sampled runtime metrics |
| `system.error_log` | Recorded internal errors |

### Lake indexers

| Table | Description |
| --- | --- |
| `system.lake_indexers` | Configured and dynamic SQS/Kafka lake indexers, state, lag, and manifest epochs |
| `system.lake_indexer_offsets` | Per-partition Kafka committed offsets, high watermarks, and lag |
| `system.lake_indexer_errors` | Recent indexing failures and dead-letter actions |

```sql
SELECT name, storage_mode, total_rows, parts_count
FROM system.tables
ORDER BY total_rows DESC;

SELECT _time, duration_ms, query
FROM system.query_log
ORDER BY duration_ms DESC
LIMIT 10;
```

## Operational and lake-indexer SQL statements

In addition to `SELECT`, LynxDB SQL supports the following administrative and
introspection statements:

- `DESCRIBE <table>` — returns columns and inferred types for an index.
- `EXPLAIN [ANALYZE] <statement>` — returns logical and optimized query plans
  (and execution profile with `ANALYZE`).
- `SYSTEM FLUSH LOGS` — flushes buffered `system.*_log` records to disk
  (requires `admin` scope).
- **Lake indexer management** (mutations require `admin` scope; inline secret
  literals are rejected—use `credentials = '<profile>'` or `env('VAR_NAME')`):
  - `SHOW LAKE INDEXERS [LIKE '<pattern>']`
  - `SHOW CREATE LAKE INDEXER <name>`
  - `CREATE [OR REPLACE] LAKE INDEXER [IF NOT EXISTS] <name> SOURCE KAFKA|SQS (...) READ FROM S3 (...) STORE SIDECARS LOCAL|S3 (...) [SETTINGS (...)]`
  - `ALTER LAKE INDEXER <name> SET ...`
  - `DROP LAKE INDEXER [IF EXISTS] <name>`
  - `SYSTEM PAUSE | RESUME | FLUSH | BACKFILL LAKE INDEXER <name>`

See [Event-Driven Lake Indexing](../guides/lake-event-driven.md#managing-dynamic-workers-at-runtime-via-sql)
for full DDL examples.

## Error kinds and unsupported features

SQL compile errors return a structured kind and source span (`line`, `column`,
and optional `hint`):

- `syntax` — grammar error
- `semantic` — unknown/ambiguous column, invalid clause placement, or schema mismatch
- `type` — incompatible operand or function argument types
- `unsupported_function` — function not implemented in LynxDB SQL
- `unsupported_feature` — parsed SQL feature not executed by LynxDB

Notable SQL features that are **not supported**:

- Data modification statements (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE TABLE`) — ingest data through the [Ingest API](../api/ingest.md) or `lynxdb ingest`.
- `WITH RECURSIVE` CTEs.
- Prepared/bind parameters (`$1`, `?`).
- `GROUPS` window frames (use `ROWS` or `RANGE`).
- `DISTINCT` on aggregates other than `COUNT(DISTINCT expr)`.
- `SELECT DISTINCT *`, `UNION` (distinct), `INTERSECT`, `EXCEPT`, and `NATURAL JOIN` on open-schema tables (list columns explicitly or use `ON`/`USING`).
- `SHOW TABLES` on `/api/v1/sql` (supported on `/ch`; otherwise query `SELECT * FROM system.tables`).
- Table-valued functions (`s3()`, `parquet()`, `iceberg()`, `ndjson()`) are parsed into IR for embedded engine callers (`TableFuncResolver`), while CLI and server users query external lakes via `--lake`, registered external tables (`/api/v1/tables/external`), or quoted URIs in `FROM` (`FROM "s3://..."`, `FROM "iceberg://..."`).
