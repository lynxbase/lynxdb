---
title: SQL syntax and schema-on-read
sidebar_label: Syntax and schema-on-read
description: Identifier resolution for nested log fields, timestamps, JSON operators, SQL data types, and DuckDB-style clauses in LynxDB.
---

# SQL syntax and schema-on-read

LynxDB stores semi-structured log events, OpenTelemetry records, and Parquet
rows where fields are discovered at read time. Every index and external scan
exposes an open schema containing two always-known columns:

| Column | Type | Notes |
| --- | --- | --- |
| `_time` | `TIMESTAMP` | Event timestamp. `@timestamp` is accepted as an alias for `_time`. |
| `_raw` | `STRING` (nullable) | Raw unparsed event line when ingested from text logs. |

All other columns—including nested JSON paths such as `http.status` or
`resource.attributes.service.name`—are resolved dynamically at read time.

## Dotted-path identifier resolution

In standard SQL, `a.b` always means column `b` of table `a`. In log analytics,
`http.status` usually means a nested field on a single open-schema index.
LynxDB resolves identifiers deterministically in four stages:

1. **Single quoted identifier** (`"a.b.c"` or `` `a.b.c` ``): always treated as
   one literal column name and never split on `.`.
2. **Active `FROM` alias prefix**: if the first segment matches an active table
   alias in `FROM` (or `system.<table>.<column>`), LynxDB strips the alias on a
   single-table query and qualifies the reference (`alias.field`) across
   multi-table joins.
3. **Closed-schema lookup**: for CTEs, derived tables, and post-aggregate or
   post-window scopes where output columns are known, LynxDB matches exact
   column names first and then object-typed prefixes. Ambiguous matches fail
   with a `semantic` error.
4. **Open-schema nested path**: on a single open-schema table, an unmatched
   multi-segment identifier such as `http.status` or `user.plan` resolves to
   the nested field path `http.status` / `user.plan` with dynamic type `Any`.

:::note Multi-table joins on open-schema indexes
When joining two or more open-schema tables, unqualified column references and
unaliased dotted paths are ambiguous. Give each table an alias and qualify
columns with it (for example `a.http.status = b.status`).
:::

```sql
-- Single open-schema table: http.status resolves to nested field "http.status"
SELECT http.status, count(*) AS n
FROM main
GROUP BY http.status;

-- Multi-table join: alias prefix disambiguates each side
SELECT a.request_id, a.http.status, b.region
FROM access_logs AS a
INNER JOIN hosts AS b ON a.host = b.host;
```

## Timestamps and `@timestamp`

`@timestamp` is automatically mapped to `_time`:

```sql
SELECT date_trunc('minute', @timestamp) AS bucket, count(*) AS events
FROM main
WHERE @timestamp >= now() - INTERVAL '1 hour'
GROUP BY ALL
ORDER BY bucket
```

## JSON access operators

LynxDB supports PostgreSQL-style JSON extraction operators:

| Operator | Behavior |
| --- | --- |
| `expr -> 'key'` or `expr -> 0` | Extract JSON member or array element |
| `expr ->> 'key'` or `expr ->> 0` | Extract JSON member or array element as `STRING` |

Simple string-key chains on open-schema fields fold directly to dotted column
references when possible, avoiding JSON re-parsing at scan time.

## Literals, intervals, and casts

### Typed literals

LynxDB supports standard SQL literals (`INT`, `FLOAT`, `STRING`, `BOOL`,
`NULL`), array literals (`ARRAY['a', 'b']` or `['a', 'b']`), and typed
date/time literals:

```sql
SELECT
  DATE '2026-12-24',
  TIMESTAMP '2026-12-24T10:15:00Z',
  INTERVAL '15 minutes',
  INTERVAL '5m',
  INTERVAL 1 HOUR
```

Supported calendar and interval units: `microsecond` (`us`), `millisecond`
(`ms`), `second` (`s`, `sec`), `minute` (`m`, `min`), `hour` (`h`, `hr`),
`day` (`d`), `week` (`w`, `wk`), `month` (`mon`), `quarter` (`q`, `qtr`), and
`year` (`y`, `yr`). Variable-length units (`month`, `quarter`, `year`) can be
used in timestamp `+/-` arithmetic and `date_add` / `date_sub`.

### `CAST` and `::`

Use either `CAST(expr AS TYPE)` or PostgreSQL-style `expr::TYPE`. SQL type
names map onto LynxDB IR types:

| SQL type names | IR type |
| --- | --- |
| `INT`, `INTEGER`, `BIGINT`, `SMALLINT`, `TINYINT`, `INT2`/`4`/`8`/`32`/`64`, `UINT8`/`16`/`32`/`64`, `SIGNED`, `HUGEINT` | `Int` |
| `FLOAT`, `FLOAT4`/`8`/`32`/`64`, `DOUBLE`, `DOUBLE PRECISION`, `REAL`, `DECIMAL`, `NUMERIC` | `Float` |
| `STRING`, `TEXT`, `VARCHAR`, `CHAR`, `CHARACTER`, `CHARACTER VARYING`, `NVARCHAR`, `UUID` | `String` |
| `BOOL`, `BOOLEAN` | `Bool` |
| `TIMESTAMP`, `TIMESTAMPTZ`, `TIMESTAMP_NS`/`MS`/`US`/`S`, `TIMESTAMP [WITH\|WITHOUT] TIME ZONE`, `DATETIME`, `DATE` | `Timestamp` |
| `TIME`, `TIME [WITH\|WITHOUT] TIME ZONE`, `INTERVAL`, `DURATION` | `Duration` |
| `JSON`, `JSONB`, `VARIANT`, `ANY` | `Any` |
| `OBJECT`, `MAP`, `STRUCT` | `Object` |
| `<TYPE>[]` | `Array<TYPE>` |

## DuckDB-style analytical ergonomics

LynxDB's SQL compiler supports several analytical shorthands that reduce
boilerplate in ad-hoc log queries:

### `SELECT * EXCLUDE` and `SELECT * REPLACE`

Drop or transform selected columns while keeping all remaining fields:

```sql
SELECT * EXCLUDE (_raw, user_agent)
FROM main
LIMIT 20;

SELECT * REPLACE (round(duration_ms, 1) AS duration_ms)
FROM main
LIMIT 20;
```

### `GROUP BY ALL`

Automatically groups by every non-aggregate, non-window expression in the
`SELECT` list:

```sql
SELECT service, host, status, count(*) AS requests, avg(duration_ms) AS avg_ms
FROM main
GROUP BY ALL
ORDER BY requests DESC
```

`GROUP BY ALL` cannot be combined with `SELECT *`.

### `ORDER BY ALL`

Sorts by all output columns in `SELECT` order (supports `ORDER BY ALL DESC` and
`NULLS FIRST` / `NULLS LAST`):

```sql
SELECT service, status, count(*) AS n
FROM main
GROUP BY ALL
ORDER BY ALL
```

### `QUALIFY`

Filters rows after window functions are evaluated—similar to `HAVING` for
`GROUP BY`—without wrapping the query in a subquery:

```sql
SELECT service, host, response_time
FROM main
QUALIFY row_number() OVER (PARTITION BY service ORDER BY response_time DESC) <= 3
```

### `DISTINCT` and `DISTINCT ON`

`SELECT DISTINCT col1, col2` deduplicates explicit column lists (`SELECT
DISTINCT *` is rejected on open-schema tables; list columns explicitly).

`SELECT DISTINCT ON (key)` keeps the first row per key according to `ORDER BY`:

```sql
SELECT DISTINCT ON (service) service, _time, host, message
FROM main
WHERE level = 'ERROR'
ORDER BY service, _time DESC
```
