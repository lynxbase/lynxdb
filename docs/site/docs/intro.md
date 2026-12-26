---
sidebar_position: 0
slug: /
title: What is LynxDB?
description: S3-native search and analytics database for logs, security events, and AI telemetry. Run SQL or OpenSearch PPL on local files, S3 Parquet, Apache Iceberg tables, or a server.
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# What is LynxDB?

LynxDB is an open-source, S3-native search and analytics database written in Go
for logs, security events, and AI telemetry. From a single static binary, you
can run [SQL](./sql/overview.md) or [OpenSearch PPL](./ppl/overview.md) on
local files, standard input, Parquet files on S3, Apache Iceberg tables, or a
persistent server.

## One binary, three ways to run it

| Workload | How to run it |
| --- | --- |
| Inspect a local log, JSON, CSV, or Parquet file, or pipe `kubectl logs` | [Pipe mode](./getting-started/pipe-mode.md) (`--file`) |
| ![AWS](pathname:///img/logos/aws-mono.svg) Query ![Apache Parquet](pathname:///img/logos/parquet-color.svg) Parquet prefixes on S3 or ![Apache Iceberg](pathname:///img/logos/iceberg-color.svg) Apache Iceberg v2/v3 tables directly, with optional `.lxidx` sidecars | [Lake queries](./sql/getting-started.md#query-s3-parquet-and-iceberg-lakes) (`--lake`) and [event-driven lake indexing](./guides/lake-event-driven.md) |
| Ingest continuously and query over REST or ClickHouse HTTP on local, tiered, or S3-primary storage | [Server mode](./getting-started/server-mode.md) |

### Files and pipes

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```bash
lynxdb sql --file access.log \
  "SELECT uri, count(*) AS n FROM main WHERE status >= 500 GROUP BY ALL ORDER BY n DESC LIMIT 10"
```

</TabItem>
<TabItem value="ppl" label="PPL">

```bash
lynxdb query --file access.log 'source=main status>=500 | top 10 uri'
```

</TabItem>
</Tabs>

For local text, JSON, NDJSON, CSV, and TSV inputs, the CLI loads rows into an
ephemeral index named `main` and removes it on exit. Local Parquet files are
scanned directly without creating temporary parts on disk.

### S3 Parquet and Apache Iceberg lakes

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```bash
lynxdb sql --lake s3://my-lake/otel/ --index-prefix s3://my-indexes/otel/ \
  "SELECT service, count(*) AS errors FROM main WHERE status >= 500 GROUP BY ALL ORDER BY errors DESC"
```

</TabItem>
<TabItem value="ppl" label="PPL">

```bash
lynxdb query --lake s3://my-lake/otel/ --index-prefix s3://my-indexes/otel/ \
  'source=main status>=500 | stats count() as errors by service | sort - errors'
```

</TabItem>
</Tabs>

LynxDB reads Parquet files and Apache Iceberg v2/v3 tables directly on object
storage, pruning row groups and files with Parquet statistics and optional
`.lxidx` or Iceberg `.puffin` sidecars built offline (`lynxdb index-lake`) or
continuously from Amazon SQS and Apache Kafka.

### Persistent server

Start `lynxdb server` in one terminal, then ingest and query stored indexes or
registered external lake tables over HTTP:

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```bash
lynxdb ingest access.log
lynxdb sql "SELECT uri, count(*) AS n FROM main WHERE status >= 500 GROUP BY ALL ORDER BY n DESC LIMIT 10"
```

</TabItem>
<TabItem value="ppl" label="PPL">

```bash
lynxdb ingest access.log
lynxdb query 'source=main status>=500 | top 10 uri'
```

</TabItem>
</Tabs>

Each index is a columnar store partitioned by time with token, n-gram, and
zone-map filters, local NVMe and S3-tiered or S3-primary storage, and an
out-of-core spill engine. Beyond the CLI, the server accepts data over
[NDJSON, Elasticsearch `_bulk`, OpenTelemetry (logs and traces), Splunk HEC,
and syslog](./guides/ingest-data.md).

## Query languages on one relational IR

Every query language in LynxDB compiles into the same canonical relational
intermediate representation ([`pkg/ir`](./contributing/ir.md)), runs through the
same optimizer, and executes on the same vectorized columnar engine and storage
pruning path.

| Language | Status | Entry points |
| --- | --- | --- |
| **[SQL](./sql/overview.md)** | Supported | `lynxdb sql`, `lynxdb query --sql`, `/api/v1/sql`, ClickHouse HTTP `/ch` |
| **[OpenSearch PPL](./ppl/overview.md)** | Supported | `lynxdb query`, `/api/v1/query`, `/api/v1/query/stream` |
| **LogsQL** | Coming soon | Not yet supported; planned as a third frontend targeting the same relational IR |

Because all dialects share one relational representation, queries written in
SQL or PPL operate over the same local indexes, S3 Parquet prefixes, Iceberg
tables, and `system.*` introspection tables with the same execution performance:

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT host, count(*) AS errors, quantile(0.95)(response_time) AS p95
FROM main
WHERE level = 'ERROR' AND _time >= now() - INTERVAL '1 hour'
GROUP BY ALL
ORDER BY errors DESC
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main level=ERROR earliest=-1h
| stats count() as errors, p95(response_time) as p95 by host
| sort - errors
```

</TabItem>
</Tabs>

:::info LogsQL support
LogsQL (VictoriaLogs query syntax) is on the roadmap and is not yet accepted by
the CLI or HTTP endpoints. When added, it will compile into the same relational
IR (`pkg/ir`) so LogsQL, SQL, and PPL share identical filtering, aggregation,
join, and lake-pruning execution.
:::

## Next steps

- [Installation](./getting-started/install.md) to install a pre-built binary, build from source, or run in Docker.
- [Quick start](./getting-started/quickstart.md) to run your first queries on sample data.
- [SQL guide](./sql/overview.md) for SQL syntax, full-text search, lake queries, ClickHouse HTTP, and `system.*` tables.
- [PPL guide](./ppl/overview.md) for OpenSearch PPL pipelines, commands, and functions.
- [Architecture](./architecture/overview.md) for storage, sidecars, and query execution.
