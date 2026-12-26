---
title: SQL in LynxDB
sidebar_label: Overview
description: Run analytical and full-text SQL queries over LynxDB indexes, local files, S3 Parquet, Apache Iceberg tables, and system tables.
---

# SQL overview

LynxDB includes a native SQL frontend (`pkg/sql`) that compiles SQL statements
into the same canonical relational intermediate representation
([`pkg/ir`](../contributing/ir.md)) used by [OpenSearch PPL](../ppl/overview.md).
Both SQL and PPL share the same optimizer, vectorized columnar execution
engine, inverted/n-gram block pruning, and S3 Parquet / Apache Iceberg lake
scanners.

```sql
SELECT
  service,
  count(*) AS errors,
  quantile(0.95)(response_time) AS p95_ms
FROM main
WHERE status >= 500 AND _time >= now() - INTERVAL '1 hour'
GROUP BY ALL
ORDER BY errors DESC
LIMIT 10
```

## Entry points

The same SQL compiler runs across CLI, REST, and ClickHouse HTTP endpoints:

| Entry point | Dialect default | Target |
| --- | --- | --- |
| `lynxdb sql '<query>'` | SQL | Server, local files (`--file`), or S3/Iceberg lakes (`--lake`) |
| `lynxdb query --sql '<query>'` | SQL (`--lang sql\|ppl\|auto`) | Server, local files (`--file`), or lakes (`--lake`) |
| `lynxdb explain --sql '<query>'` | SQL (`--lang sql\|ppl\|auto`) | Compile and print plan (`--analyze` executes and profiles) |
| `POST /api/v1/sql`, `GET /api/v1/sql` | SQL | Server (`application/json`, `text/plain`, `application/sql`; `json`, `ndjson`, `csv`, `tsv`) |
| `POST /api/v1/sql/explain`, `GET /api/v1/sql/explain` | SQL | Server compiler (`analyze=true` runs and profiles) |
| `POST /api/v1/query` with `"lang": "sql"` or `"lang": "auto"` | PPL unless overridden | Server unified query endpoint |
| `POST /ch`, `GET /ch` | SQL | ClickHouse HTTP-compatible endpoint (`FORMAT ...`, `/ch/ping`) |

## One relational engine across dialects

LynxDB compiles every query language to one relational IR (`pkg/ir`) before
optimization and execution:

- **SQL** — analytical SQL with DuckDB ergonomics (`GROUP BY ALL`, `ORDER BY ALL`,
  `QUALIFY`, `SELECT * EXCLUDE/REPLACE`, lateral `SELECT` aliases, `UNNEST`),
  ClickHouse shorthands (`countIf`, `quantile(0.99)(x)`, `toStartOf*`,
  `LIMIT n BY`), Splunk-style log parsing (`grok`, `log_pattern`, `p95`/`p99`,
  `bin`, `sma`/`wma`), full-text search (`MATCH`, `@@@`, `@@`), `system.*`
  introspection, and lake indexer DDL.
- **[OpenSearch PPL](../ppl/overview.md)** — pipe-oriented log exploration on
  the exact same indexes, external lakes, and `system.*` tables.
- **LogsQL (coming soon)** — not yet supported; planned as a third frontend
  targeting the same relational IR and execution engine.

## Where to go next

| Topic | Page |
| --- | --- |
| Run SQL on local files, S3/Iceberg lakes, server, and HTTP | [Getting started](./getting-started.md) |
| Grok, regex, `eval` chains, `stats`/percentiles, trends, and PPL-to-SQL mapping | [Log analytics](./log-analytics.md) |
| Schema-on-read dotted paths, types, casts, JSON access, DuckDB ergonomics | [Syntax and schema-on-read](./syntax-and-schema.md) |
| Joins, subqueries, CTEs, set operations, and window functions | [Queries, joins, and windows](./queries-and-joins.md) |
| Full-text search (`MATCH`, `@@@`, `@@`) and scalar/aggregate function reference | [Search and functions](./search-and-functions.md) |
| `/api/v1/sql`, ClickHouse HTTP `/ch`, `system.*` tables, lake indexer DDL, limits | [HTTP, ClickHouse API, and system tables](./http-and-system-tables.md) |
