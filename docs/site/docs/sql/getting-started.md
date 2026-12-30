---
title: Getting started with SQL
sidebar_label: Getting started
description: Run SQL queries on local files, standard input, S3 Parquet, Apache Iceberg tables, and a LynxDB server.
---

# Getting started with SQL

If LynxDB is not installed yet, start with [Installation](../getting-started/install.md).

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Query local files and standard input

Pass `--file` (`-f`) to `lynxdb sql` to query a local file, glob pattern, or
standard input (`-`) without starting a server. The input is exposed as the
table `main`.

```bash
lynxdb sql --file access.ndjson \
  "SELECT service, count(*) AS errors FROM main WHERE status >= 500 GROUP BY ALL ORDER BY errors DESC"
```

Query multiple files with a glob, or pipe standard input with `--file -`:

```bash
lynxdb sql --file '/var/log/app/*.log' \
  "SELECT level, count(*) AS n FROM main GROUP BY level ORDER BY n DESC"

cat access.ndjson | lynxdb sql --file - \
  "SELECT path, avg(response_time) AS avg_ms FROM main GROUP BY path ORDER BY avg_ms DESC LIMIT 5"
```

When all matched `--file` inputs are uncompressed Parquet files (and neither
`--source` nor `--sourcetype` is set), LynxDB scans them directly in zero-copy
mode without creating temporary on-disk index parts:

```bash
lynxdb sql --file 'otel/*.parquet' \
  "SELECT ServiceName, count(*) AS errors FROM main WHERE SeverityNumber >= 17 GROUP BY ALL ORDER BY errors DESC"
```

Export query results directly to Parquet with `-o`:

```bash
lynxdb sql --file events.parquet \
  "SELECT * FROM main WHERE status >= 500" -o errors.parquet
```

## Query S3 Parquet and Iceberg lakes

Use `--lake` to query an external S3 Parquet prefix or Apache Iceberg v2/v3
table directly from the CLI. As with `--file`, the table is queried as `main`.

<Tabs>
<TabItem value="parquet" label="S3 Parquet" default>

```bash
# Scan an S3 Parquet prefix directly
lynxdb sql --lake s3://my-lake/otel/ \
  "SELECT service, count(*) AS n FROM main WHERE status >= 500 GROUP BY ALL"

# Attach .lxidx sidecars from a shadow S3 prefix (--index-prefix) or local NVMe (--index-dir)
lynxdb sql \
  --lake s3://my-lake/otel/ \
  --index-prefix s3://my-indexes/otel/ \
  "SELECT service, count(*) AS n FROM main WHERE MATCH(body, 'timeout') GROUP BY ALL"
```

</TabItem>
<TabItem value="iceberg" label="Apache Iceberg">

```bash
# Query the current snapshot of an Apache Iceberg v2/v3 table
lynxdb sql --lake iceberg://my-lake/warehouse/otel/logs \
  "SELECT service, count(*) AS errors FROM main WHERE status >= 500 GROUP BY ALL"

# Pin a specific Iceberg snapshot with --lake-snapshot
lynxdb sql \
  --lake iceberg://my-lake/warehouse/otel/logs \
  --lake-snapshot 74129384712 \
  "SELECT count(*) FROM main"
```

</TabItem>
<TabItem value="aws" label="Server SQL URIs">

On a running server, query registered external tables (created via
`POST /api/v1/tables/external`) or quote an S3 or Iceberg URI directly in `FROM`
(subject to `ingest.load` allowlists):

```sql
SELECT service, count(*) AS errors
FROM "iceberg://my-lake/warehouse/otel/logs@snapshot=74129384712"
WHERE status >= 500
GROUP BY ALL;

SELECT count(*)
FROM "iceberg:rest://catalog.internal:8181/otel.logs";
```

</TabItem>
</Tabs>

See [Event-Driven Lake Indexing](../guides/lake-event-driven.md) and
[`lynxdb index-lake`](../cli/index-lake.md) for building and maintaining sidecars.

## Query a running server

Without `--file` or `--lake`, `lynxdb sql` sends the query to `POST /api/v1/sql`
on the configured server (`--server`, default `http://localhost:3100`):

```bash
lynxdb sql --since 1h \
  "SELECT host, count(*) AS errors, quantile(0.95)(response_time) AS p95
   FROM main
   WHERE status >= 500
   GROUP BY ALL
   ORDER BY errors DESC
   LIMIT 10"
```

You can also invoke SQL through `lynxdb query` using `--sql` or `--lang sql`:

```bash
lynxdb query --sql "SELECT count(*) FROM main" --since 15m
```

### Query over HTTP

Send raw SQL with `Content-Type: text/plain` or `application/sql`, or send a
JSON body to `/api/v1/sql`:

```bash
curl -s http://localhost:3100/api/v1/sql \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT status, count(*) AS n FROM main GROUP BY ALL ORDER BY n DESC"
```

Export a result page as CSV, TSV, or NDJSON by setting `format`:

```bash
curl -sG 'http://localhost:3100/api/v1/sql' \
  --data-urlencode 'q=SELECT host, count(*) AS n FROM main GROUP BY host' \
  --data-urlencode 'format=csv'
```

For incremental SQL query results instead of an export of an already computed
page, use [`/api/v1/query/stream` with `lang: "sql"`](./http-and-system-tables.md#incremental-results-versus-row-oriented-exports).

### Query via ClickHouse HTTP (`/ch`)

Point ClickHouse-compatible tools, Grafana plugins, or `curl` at `/ch`:

```bash
curl -s 'http://localhost:3100/ch' \
  --data-binary "SELECT host, count(*) AS n FROM main GROUP BY host FORMAT JSONEachRow"
```

See [HTTP, ClickHouse API, and system tables](./http-and-system-tables.md) for
authentication headers, output formats, and ClickHouse settings.

## Inspect query plans with `EXPLAIN`

Use `lynxdb sql --explain`, `lynxdb explain --sql`, or the SQL `EXPLAIN`
statement to inspect the logical plan, optimized IR plan, and optimizer rules:

```bash
lynxdb sql --explain \
  "SELECT host, count(*) AS n FROM main WHERE status >= 500 GROUP BY host ORDER BY n DESC LIMIT 5"
```

To inspect an index's columns and types on the server:

```sql
DESCRIBE main;
```
