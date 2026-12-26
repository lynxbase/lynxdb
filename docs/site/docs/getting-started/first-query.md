---
sidebar_position: 5
title: Write your first query
sidebar_label: Your First Query
description: SQL and OpenSearch PPL basics in LynxDB - search, filter, aggregate, sort, and extract fields.
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Your First Query

LynxDB runs both [SQL](../sql/overview.md) and [OpenSearch PPL](../ppl/overview.md)
on the same relational engine. Use the **SQL / PPL** switcher in any query
block below—your choice syncs across the entire documentation site.

The examples run over lines such as:

```text
2025-01-15T08:00:00.105Z host=web-03 level=ERROR method=GET path=/api/v1/users status=502 user=grace response_time=786 bytes=32228 msg="GET /api/v1/users completed"
```

Run SQL queries with `lynxdb sql --file access.log '<query>'` (or `lynxdb sql '<query>'` on a server), and PPL queries with `lynxdb query --file access.log '<query>'` (or `lynxdb query '<query>'`).

## Search

In PPL, bare words after `source=main` match tokens across *every* string field
of an event, case-insensitively. In SQL, full-text `MATCH(column, 'terms')`
targets a specific column while `WHERE` predicates match exact values:

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT * FROM main WHERE MATCH(msg, 'connection refused');
SELECT * FROM main WHERE level = 'ERROR' AND host LIKE 'web-%';
SELECT * FROM main WHERE status >= 500;
SELECT * FROM main WHERE level IN ('WARN', 'ERROR') AND host != 'api-01';
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main "connection refused"
source=main level=ERROR host=web-*
source=main status>=500
source=main level IN (WARN, ERROR) NOT host=api-01
```

</TabItem>
</Tabs>

For multi-field bare-word search across all string fields at once (no SQL
equivalent), use PPL:

```ppl
source=main error
```

See [SQL search](../sql/search-and-functions.md) and [PPL search semantics](../ppl/search-and-types.md).

## Filter

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT * FROM main WHERE status >= 500 AND response_time > 700;
SELECT * FROM main WHERE path LIKE '/api/v1/auth%';
SELECT * FROM main WHERE level = 'ERROR' OR status = 503;
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main | where status >= 500 AND response_time > 700
source=main | where like(path, '/api/v1/auth%')
source=main | where level = "ERROR" OR status = 503
```

</TabItem>
</Tabs>

## Aggregate

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT count(*) FROM main;
SELECT host, count(*) AS errors FROM main WHERE level = 'ERROR' GROUP BY host;
SELECT
  host,
  count(*) AS requests,
  avg(response_time) AS avg_ms,
  quantile(0.95)(response_time) AS p95_ms
FROM main
GROUP BY host;
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main | stats count()
source=main level=ERROR | stats count() as errors by host
source=main | stats count() as requests, avg(response_time) as avg_ms, p95(response_time) as p95_ms by host
```

</TabItem>
</Tabs>

Name aggregates with `AS` so later clauses or commands can refer to them.

## Sort and limit

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT count(*) AS errors, path
FROM main
WHERE level = 'ERROR'
GROUP BY path
ORDER BY errors DESC
LIMIT 3
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main level=ERROR | stats count() as errors by path | sort - errors | head 3
```

</TabItem>
</Tabs>

```text
errors,path
40,/api/v1/users
38,/api/v1/orders
35,/api/v1/search
```

In PPL, `sort - errors` sorts descending and `top 3 path` is a shorthand for
the three most frequent values with their counts.

## Choose columns

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT host, status, msg FROM main;
SELECT * EXCLUDE (_raw) FROM main;
SELECT response_time AS rt FROM main;
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main | fields host, status, msg
source=main | fields - _raw
source=main | rename response_time as rt
```

</TabItem>
</Tabs>

## Compute fields and error rates

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT
  round(count(*) FILTER (WHERE status >= 500) * 100.0 / count(*), 1) AS error_pct,
  count(*) FILTER (WHERE status >= 500) AS errors,
  path,
  count(*) AS total
FROM main
GROUP BY path
ORDER BY error_pct DESC
LIMIT 3
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main
| stats count() as total, count(eval(status >= 500)) as errors by path
| eval error_pct = round(errors * 100.0 / total, 1)
| sort - error_pct
| head 3
```

</TabItem>
</Tabs>

```text
error_pct,errors,path,total
25.5,28,/api/v1/users,110
24.8,25,/api/v1/health,101
22.5,27,/api/v1/orders,120
```

Integer division truncates in both dialects, so multiply by `100.0` for a
percentage. In PPL, write spaces around `-` and `*` in arithmetic (`bytes * 8`,
not `bytes*8`).

## Count over time

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT date_trunc('minute', _time) AS bucket, level, count(*) AS n
FROM main
GROUP BY ALL
ORDER BY bucket;

SELECT time_bucket('5m', _time) AS bucket, host, count(*) AS n
FROM main
GROUP BY ALL
ORDER BY bucket;
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main | timechart span=1m count() by level
source=main | stats count() by span(_time, 5m), host
```

</TabItem>
</Tabs>

See [Time series](../ppl/time-series.md) and [SQL datetime functions](../sql/search-and-functions.md#date-and-time).

## Extract fields

Extract structured values from text using `regexp_extract` in SQL or `parse`
with named capture groups in PPL:

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```sql
SELECT
  count(*) AS n,
  regexp_extract(msg, '([A-Z]+) \S+ completed', 1) AS verb
FROM main
GROUP BY verb
ORDER BY n DESC
```

</TabItem>
<TabItem value="ppl" label="PPL">

```ppl
source=main
| parse msg '(?<verb>[A-Z]+) (?<route>\S+) completed'
| stats count() as n by verb
| sort - n
```

</TabItem>
</Tabs>

```text
n,verb
260,PUT
251,GET
249,DELETE
240,POST
```

For multi-field extraction (`parse`, `rex`, `grok`, `spath`), see
[Field Extraction](../guides/field-extraction.md).

## Quick reference

| Operation | SQL | PPL |
| --- | --- | --- |
| Select source | `FROM main` | `source=main` |
| Filter rows | `WHERE status >= 500` | `where status >= 500` |
| Aggregate | `SELECT host, count(*) AS n FROM main GROUP BY host` | `stats count() as n by host` |
| Compute column | `bytes / 1024.0 AS kb` | `eval kb = bytes / 1024.0` |
| Sort & limit | `ORDER BY n DESC LIMIT 10` | `sort - n \| head 10` |
| Keep / drop columns | `SELECT host, status` / `SELECT * EXCLUDE (_raw)` | `fields host, status` / `fields - _raw` |
| Deduplicate | `SELECT DISTINCT ON (host) ...` | `dedup host` |
| Time bucket | `time_bucket('5m', _time)` | `timechart span=5m ...` |
| Regex extract | `regexp_extract(msg, '([A-Z]+) .*', 1)` | `parse msg '(?<verb>[A-Z]+) .*'` |

## Next steps

- [SQL overview](../sql/overview.md): syntax, joins, window functions, full-text search, and system tables
- [Getting started with PPL](../ppl/getting-started.md): a longer PPL walkthrough
- [Examples](../ppl/examples.md): worked queries for common log questions
