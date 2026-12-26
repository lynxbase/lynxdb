---
title: SQL queries, joins, and window functions
sidebar_label: Queries, joins, and windows
description: SELECT clauses, joins, CTEs, subqueries, set operations, and window functions supported in LynxDB SQL.
---

# Queries, joins, and window functions

## Clauses and evaluation order

LynxDB evaluates `SELECT` clauses in standard logical order:

1. `FROM` (indexes, quoted external S3/Iceberg URIs, CTEs, derived tables, `JOIN`, `UNNEST`)
2. `WHERE` (boolean filter; aggregates and window functions are disallowed)
3. `GROUP BY` (`GROUP BY expr`, positional `GROUP BY 1`, `SELECT` aliases, or `GROUP BY ALL`)
4. `HAVING` (post-aggregate filter)
5. `WINDOW` / `OVER` (window functions)
6. `QUALIFY` (post-window filter; supports `SELECT` window aliases)
7. `SELECT` projection (including lateral column aliases) and `DISTINCT` / `DISTINCT ON`
8. Set operations (`UNION`, `INTERSECT`, `EXCEPT`)
9. `ORDER BY` (expressions, positional `ORDER BY 1`, `SELECT` aliases, `ORDER BY ALL`, `NULLS FIRST` / `NULLS LAST`)
10. `LIMIT n [OFFSET m] BY ...` (ClickHouse per-group row limit)
11. `LIMIT` / `OFFSET`

`FROM`-less queries such as `SELECT 1 + 2` or `SELECT version()` evaluate over
a single empty row.

## Filtering and predicates

`WHERE`, `HAVING`, and `QUALIFY` support:

- Comparison: `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `<=>`, `IS [NOT] DISTINCT FROM`
- Boolean logic: `AND`, `OR`, `NOT`
- Null and boolean checks: `IS NULL`, `IS NOT NULL`, `IS TRUE`, `IS FALSE`,
  `IS NOT TRUE`, `IS NOT FALSE`
- Ranges: `[NOT] BETWEEN a AND b`
- Membership: `[NOT] IN (v1, v2, ...)` and `[NOT] IN (SELECT ...)` (including
  tuple membership `(a, b) IN (...)`)
- Pattern matching: `[NOT] LIKE`, `[NOT] ILIKE`, `~`, `!~`, `~*`, `!~*`,
  `[NOT] REGEXP`, `[NOT] RLIKE`, `regexp_match(...)`, `grok_match(...)`
- Conditionals: `CASE WHEN ... THEN ... ELSE ... END`, `IF(cond, a, b)`,
  `multiIf(c1, v1, ..., else_v)`, `COALESCE(...)`, `NULLIF(a, b)`
- Full-text search: `MATCH`, `MATCH_PHRASE`, `@@@`, `@@` (see [Search and functions](./search-and-functions.md))

## Grouping and aggregation

```sql
SELECT
  time_bucket('5m', _time) AS bucket,
  service,
  count(*) AS total,
  countIf(status >= 500) AS errors,
  p95(response_time) AS p95_ms,
  argMax(path, response_time) AS slowest_path
FROM main
WHERE _time >= now() - INTERVAL '1 hour'
GROUP BY 1, 2
HAVING count(*) >= 10
ORDER BY bucket DESC, errors DESC
```

- **Positional references**: `GROUP BY 1, 2` and `ORDER BY 1 DESC` refer to
  1-based `SELECT` targets.
- **`SELECT` aliases**: aliases declared in `SELECT` can be referenced in
  later `SELECT` expressions (lateral aliases), `GROUP BY`, `HAVING`, `QUALIFY`,
  `ORDER BY`, and `LIMIT BY`.
- **Filtered aggregates**: any aggregate accepts `FILTER (WHERE <condition>)`,
  and common aggregates also accept ClickHouse `*If` shorthands (`countIf`,
  `sumIf`, `avgIf`, `p95If`, `quantileIf(0.99)(x, cond)`, and more).
- **`DISTINCT` aggregates**: `COUNT(DISTINCT expr)`, `ARRAY_AGG(DISTINCT expr)`
  / `LIST(DISTINCT expr)`, and `STRING_AGG(DISTINCT expr, sep)` are supported.

## Joins

LynxDB supports the following join types:

| Join type | Notes |
| --- | --- |
| `INNER JOIN` (or `JOIN`) | Matching rows from both sides |
| `LEFT [OUTER] JOIN` | All left rows, nulls for unmatched right columns |
| `RIGHT [OUTER] JOIN` | All right rows, nulls for unmatched left columns |
| `FULL [OUTER] JOIN` | All rows from both sides |
| `CROSS JOIN` (or comma-separated `FROM a, b`) | Cartesian product |
| `SEMI JOIN` / `LEFT SEMI JOIN` / `RIGHT SEMI JOIN` | Rows with at least one match on the other side |
| `ANTI JOIN` / `LEFT ANTI JOIN` / `RIGHT ANTI JOIN` | Rows with no match on the other side |

Join conditions can use `ON`, `USING (col1, ...)`, or `NATURAL JOIN` (`NATURAL
JOIN` requires known closed schemas such as CTEs or derived tables; use `ON` or
`USING` for open-schema indexes).

Equi-join equality conjuncts in `ON` are extracted into hash-join keys, and any
non-equality predicates remain as residual join filters:

```sql
SELECT a._time, a.service, a.host, b.owner_team
FROM app_logs AS a
LEFT JOIN service_catalog AS b
  ON a.service = b.service AND a.env = b.env
WHERE a.status >= 500
LIMIT 50
```

## Subqueries

LynxDB supports:

- **Derived tables** in `FROM`: `FROM (SELECT ...) AS sub` (with optional
  column alias list `AS sub(c1, c2)` on closed schemas).
- **`IN` / `NOT IN` subqueries**: `WHERE host IN (SELECT host FROM alert_hosts)`.
- **`EXISTS` / `NOT EXISTS` subqueries**: uncorrelated and correlated
  outer-equals-inner `EXISTS` predicates. Correlated equality predicates are
  lowered to vectorized ValueSet semi-joins:

```sql
SELECT e._time, e.host, e.message
FROM errors AS e
WHERE EXISTS (
  SELECT 1
  FROM deployments AS d
  WHERE d.host = e.host AND d.status = 'failed'
)
```

- **Scalar subqueries**: single-column, single-value subqueries in expressions.

## Common Table Expressions (`WITH`)

Use `WITH` to structure multi-stage queries. CTEs referenced more than once are
automatically materialized so they execute once; single-reference CTEs are
inlined unless annotated explicitly:

```sql
WITH slow_requests AS MATERIALIZED (
  SELECT service, host, response_time
  FROM main
  WHERE response_time > 500
),
by_service AS NOT MATERIALIZED (
  SELECT service, count(*) AS slow_count, avg(response_time) AS avg_ms
  FROM slow_requests
  GROUP BY service
)
SELECT *
FROM by_service
ORDER BY slow_count DESC
```

`WITH RECURSIVE` is not supported and returns an `unsupported_feature` error.

## Set operations

LynxDB supports `UNION`, `UNION ALL`, `INTERSECT`, `INTERSECT ALL`, `EXCEPT`,
and `EXCEPT ALL`. Right-hand branches are aligned positionally to the left-hand
branch's column names:

```sql
SELECT host, status FROM web_logs WHERE status >= 500
UNION ALL
SELECT host, status FROM api_logs WHERE status >= 500
```

`UNION` (distinct), `INTERSECT`, and `EXCEPT` require explicit column lists
rather than `SELECT *` on open-schema tables.

## Window functions

Window functions evaluate across partitions without collapsing rows. Both
window-only functions (`row_number`, `rank`, `dense_rank`, `percent_rank`,
`cume_dist`, `ntile`, `lag`, `lead`, `first_value`, `last_value`, `nth_value`,
`moving_avg` / `sma`, `weighted_moving_avg` / `wma`) and aggregate functions
(`sum`, `avg`, `count`, `min`, `max`, etc.) work with `OVER (...)`:

```sql
SELECT
  service,
  _time,
  response_time,
  sma(response_time) OVER w AS rolling_sma,
  wma(response_time) OVER w AS rolling_wma,
  lag(response_time, 1) OVER w AS prev_ms,
  row_number() OVER (PARTITION BY service ORDER BY response_time DESC) AS rn
FROM main
WINDOW w AS (
  PARTITION BY service
  ORDER BY _time
  ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
)
QUALIFY rn <= 5
```

- **Frames**: `ROWS` and `RANGE` frames are supported with
  `UNBOUNDED PRECEDING`, `N PRECEDING`, `CURRENT ROW`, `N FOLLOWING`, and
  `UNBOUNDED FOLLOWING`. `GROUPS` frames are not supported.
- **Default frame**: when `ORDER BY` is present without an explicit frame,
  LynxDB follows the SQL standard (`RANGE BETWEEN UNBOUNDED PRECEDING AND
  CURRENT ROW`). Without `ORDER BY`, the frame is the entire partition.
- **Named windows**: declare reusable specs with `WINDOW w AS (...)` and
  reference them via `OVER w` or `OVER (w ...)`.
- Window functions sharing the same `(PARTITION BY, ORDER BY, frame)` are
  grouped into a single IR window operator.
