---
title: Log, trace, and time-series analytics in SQL
sidebar_label: Log analytics
description: Practical SQL patterns for parsing raw logs with Grok and regex, chained eval calculations, conditional stats, percentiles, time trends, moving averages, and Splunk/PPL equivalents.
---

# Log, trace, and time-series analytics

LynxDB SQL combines DuckDB ergonomics and ClickHouse analytical shorthands with
schema-on-read log parsing so you can run Splunk-style investigations without
leaving SQL.

## Parse raw logs with Grok and regex

Use `grok`, `grok_parse`, `grok_match`, and `regexp_extract` to extract fields
from unparsed `_raw` log lines using 64 built-in Logstash/OpenSearch Grok
patterns (`COMBINEDAPACHELOG`, `COMMONAPACHELOG`, `SYSLOGBASE`, `IP`, `URI`,
`UUID`, `TIMESTAMP_ISO8601`, `LOGLEVEL`, and more).

```sql
-- Extract client IP, status code, and response time from raw Nginx logs
SELECT
  grok(_raw, '%{COMBINEDAPACHELOG}', 'clientip') AS ip,
  is_private_ip(grok(_raw, '%{COMBINEDAPACHELOG}', 'clientip')) AS is_private,
  count(*) AS hits,
  countIf(grok(_raw, '%{COMBINEDAPACHELOG}', 'response')::INT >= 500) AS err5xx,
  round(p95(grok(_raw, 'rt=%{NUMBER:rt}')::FLOAT), 3) AS p95_rt
FROM main
GROUP BY ip, is_private
ORDER BY hits DESC
LIMIT 10;
```

When a Grok pattern captures multiple fields, `grok_parse(str, pattern)` (or
2-arg `grok(str, pattern)`) returns an object. Accessing a constant key with
`->>` or `->`—including through a lateral alias—folds directly onto a single
columnar regex capture without allocating the intermediate object:

```sql
SELECT
  grok_parse(_raw, '%{COMBINEDAPACHELOG}') AS g,
  g->>'clientip' AS client_ip,
  g->>'verb' AS method,
  (g->>'response')::INT AS status,
  format_bytes((g->>'bytes')::INT) AS size
FROM main
WHERE grok_match(_raw, '%{COMBINEDAPACHELOG}')
LIMIT 20;
```

For custom regular expressions, use regex match operators (`~`, `~*`, `!~`,
`!~*`, `REGEXP`, `RLIKE`) and named capture groups in `regexp_extract` or
`regexp_extract_all`:

```sql
-- Extract named groups (?P<name>...) or (?<name>...) from syslog lines
SELECT
  regexp_extract(_raw, 'Invalid user (?<user>\S+) from (?<ip>\S+)', 'user') AS invalid_user,
  regexp_extract(_raw, 'Invalid user (?<user>\S+) from (?<ip>\S+)', 'ip') AS src_ip,
  count(*) AS attempts
FROM main
WHERE _raw ~* 'invalid user'
GROUP BY ALL
ORDER BY attempts DESC
LIMIT 10;
```

## Chained calculations (`eval` in SQL)

Lateral column aliases let later expressions in the same `SELECT` list reuse
aliases defined by earlier targets, matching Splunk `eval` chains without
nested subqueries:

```sql
SELECT
  service,
  path,
  duration_ms / 1000.0 AS dur_sec,
  multiIf(
    dur_sec >= 1.0, 'critical',
    dur_sec >= 0.2, 'slow',
    'ok'
  ) AS tier,
  concat(service, ':', tier) AS alert_key
FROM main
ORDER BY dur_sec DESC
LIMIT 20;
```

`multiIf(c1, v1, c2, v2, ..., default)` compiles to `CASE` and mirrors Splunk's
multi-branch `case(...)` function.

## Aggregations, error rates, and percentiles (`stats`)

Combine `GROUP BY`, ClickHouse `*If` conditional aggregates (or SQL `FILTER`),
Splunk percentile shorthands (`p50`, `p90`, `p95`, `p99`, `p999`), and
`argMax`/`argMin` to summarize service health in one pass:

```sql
SELECT
  service,
  count(*) AS events,
  countIf(level = 'ERROR') AS errors,
  round(errors * 100.0 / events, 1) AS err_pct,
  p50(duration_ms) AS p50_ms,
  p95(duration_ms) AS p95_ms,
  p99(duration_ms) AS p99_ms,
  argMax(path, duration_ms) AS slowest_path,
  argMax(trace_id, duration_ms) AS slowest_trace
FROM main
WHERE _time >= now() - INTERVAL '1 hour'
GROUP BY service
ORDER BY errors DESC, p95_ms DESC;
```

## Time buckets, histograms, and trendlines

### Time-series bucketing and moving averages

Use `time_bucket`, `date_trunc`, `bin`, or ClickHouse `toStartOf*` helpers with
`sma` (`moving_avg`) and `wma` (`weighted_moving_avg`) window functions to
build dashboard series and smooth spikes:

```sql
SELECT
  toStartOfFiveMinutes(_time) AS bucket,
  count(*) AS requests,
  countIf(status >= 500) AS errors,
  round(sma(count(*)) OVER (ORDER BY bucket ROWS BETWEEN 4 PRECEDING AND CURRENT ROW), 1) AS sma5,
  round(wma(count(*)) OVER (ORDER BY bucket ROWS BETWEEN 4 PRECEDING AND CURRENT ROW), 1) AS wma5,
  count(*) - lag(count(*)) OVER (ORDER BY bucket) AS delta
FROM main
WHERE _time >= now() - INTERVAL '6 hours'
GROUP BY bucket
ORDER BY bucket;
```

Add `PARTITION BY service` inside `OVER (...)` to compute independent moving
averages per service in the same query.

### Numeric latency histograms

Use `bin(col, width)` / `num_bucket(col, width)` for fixed-width bins or
`width_bucket(col, min, max, buckets)` for bounded equi-width histograms:

```sql
SELECT
  bin(response_time, 100) AS latency_bin_ms,
  count(*) AS hits,
  round(countIf(status >= 500) * 100.0 / count(*), 1) AS err_pct
FROM main
GROUP BY latency_bin_ms
ORDER BY latency_bin_ms;
```

## Cluster noisy logs into templates (`log_pattern`)

`log_pattern(col [, regex])` replaces variable tokens (UUIDs, IPv4 addresses,
hex literals, and numbers) with `<*>` so identical error shapes group together:

```sql
SELECT
  log_pattern(_raw) AS pattern,
  count(*) AS hits,
  any_value(_raw) AS sample
FROM main
WHERE _raw ~* 'error|failed|invalid'
GROUP BY pattern
ORDER BY hits DESC
LIMIT 10;
```

Pass a second argument to override the variable-token regex when you want to
mask additional domain identifiers.

## Top-N per group and trace drilldowns

### ClickHouse `LIMIT n BY`

Return up to `n` rows per group without writing a window subquery:

```sql
-- 3 slowest traces per service
SELECT service, trace_id, duration_ms, path
FROM main
ORDER BY service ASC, duration_ms DESC
LIMIT 3 BY service
LIMIT 30;
```

Use `LIMIT n OFFSET m BY ...` to paginate within each group (for example,
`LIMIT 1 OFFSET 1 BY service` returns the second-slowest request per service).

### `QUALIFY` with window aliases

When you also need rank or percentile-rank columns in the result, pair window
functions with `QUALIFY`:

```sql
SELECT
  service,
  trace_id,
  duration_ms,
  round(percent_rank() OVER (PARTITION BY service ORDER BY duration_ms), 3) AS pct_rank,
  row_number() OVER (PARTITION BY service ORDER BY duration_ms DESC) AS rn
FROM main
QUALIFY rn <= 3
ORDER BY service, rn;
```

## Inline array analytics with lambda expressions

When analyzing OpenTelemetry traces (`events`, `spans`, `links`), Kubernetes
pod specs (`containers`), or arrays produced by `split(...)` and
`regexp_extract_all(...)`, higher-order array functions let you filter, project,
count, sort, and fold elements per row without multiplying row counts via
`UNNEST`:

```sql
-- Find traces containing an exception event and summarize their spans inline
SELECT
  trace_id,
  service,
  array_count(spans, s -> (s->>'status')::INT >= 500) AS error_spans,
  array_first(events, e -> e.name = 'exception')->>'message' AS first_exception,
  array_transform(
    array_filter(spans, s -> (s->>'duration_ms')::FLOAT > sla_ms),
    s -> s.name
  ) AS slow_span_names,
  array_sort_by(spans, s -> (s->>'duration_ms')::FLOAT, true)[0]->>'name' AS slowest_span,
  array_reduce(spans, 0.0, (acc, s) -> acc + coalesce((s->>'duration_ms')::FLOAT, 0.0)) AS total_span_ms
FROM main
WHERE array_exists(events, e -> e.name = 'exception')
LIMIT 20;
```

ClickHouse argument order (`arrayFilter(x -> ..., arr)`, `arrayMap(x -> ..., arr)`,
`arrayExists`, `arrayAll`, `arrayCount`, `arrayFirst`, `arrayFirstIndex`,
`arraySort`, `arrayReverseSort`) works interchangeably with DuckDB/SQL
`(arr, lambda)` functions:

```sql
-- Normalize URL path segments and extracted key=value tokens on raw logs
SELECT
  service,
  array_filter(split(path, '/'), seg -> seg != '' AND seg !~ '^v[0-9]+$') AS route_parts,
  arrayFirst(kv -> kv ~ '^user=', regexp_extract_all(_raw, '[a-z_]+=\S+')) AS user_kv
FROM main
WHERE array_none(tags, t -> t = 'healthcheck')
LIMIT 20;
```

See [Lambda expressions and higher-order array functions](search-and-functions.md#lambda-expressions-and-higher-order-array-functions)
for the full signature catalog and Kleene 3-valued `NULL` rules.

## Expand arrays and URL segments (`UNNEST`)

Expand array columns or `split(...)` / `regexp_extract_all(...)` results into
rows using `FROM ..., UNNEST(...)` or `CROSS JOIN UNNEST(...)`:

```sql
-- Count top URL path segments across access logs
SELECT seg, count(*) AS hits
FROM main, UNNEST(split(path, '/')) AS seg
WHERE seg != ''
GROUP BY seg
ORDER BY hits DESC
LIMIT 10;
```

You can also use top-level `SELECT unnest(tags) AS tag, count(*) FROM main
GROUP BY tag`; use the `FROM` / `CROSS JOIN` form when you want to filter the
unnested column in `WHERE`.

## PPL / Splunk to SQL quick reference

| PPL / Splunk command | LynxDB SQL equivalent |
| --- | --- |
| `search` / `where` | `WHERE` (plus `MATCH`, `@@@`, `@@`, `~`, `~*`, `REGEXP`) |
| `eval a = ..., b = a * 2` | Lateral aliases in `SELECT`: `... AS a, a * 2 AS b` |
| `eval case(c1, v1, ...)` | `CASE WHEN ...` or `multiIf(c1, v1, ..., default)` |
| `stats count(), p95(x) by s` | `SELECT s, count(*), p95(x) FROM main GROUP BY s` |
| `stats count(eval(cond))` | `countIf(cond)` or `count(*) FILTER (WHERE cond)` |
| `stats earliest(x)` / `latest(x)` | `earliest(x)` / `latest(x)` or `argMin(x, k)` / `argMax(x, k)` |
| `eventstats avg(x) by s` | `avg(x) OVER (PARTITION BY s)` |
| `streamstats sum(x) by s` | `sum(x) OVER (PARTITION BY s ORDER BY _time ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)` |
| `timechart span=5m count() by s` | `SELECT time_bucket('5m', _time) AS bucket, s, count(*) FROM main GROUP BY ALL ORDER BY bucket` |
| `bin span=5m _time` / `bin span=100 x` | `bin(_time, '5m')` / `bin(x, 100)` / `toStartOfFiveMinutes(_time)` |
| `trendline sma5(x) wma5(x)` | `sma(x) OVER (ORDER BY bucket ROWS BETWEEN 4 PRECEDING AND CURRENT ROW)` / `wma(x) OVER (...)` |
| `grok _raw '%{COMBINEDAPACHELOG}'` | `grok(_raw, '%{COMBINEDAPACHELOG}', 'field')` or `grok_parse(_raw, '...')` |
| `rex field=_raw '(?<k>...)'` | `regexp_extract(_raw, '(?<k>...)', 'k')` or `regexp_extract_groups(_raw, '...')` |
| `regex msg='pat'` | `WHERE msg ~ 'pat'` or `WHERE msg REGEXP 'pat'` |
| `patterns msg mode=aggregation` | `SELECT log_pattern(msg) AS pattern, count(*), any_value(msg) FROM main GROUP BY pattern` |
| `dedup 3 service` | `ORDER BY _time DESC LIMIT 3 BY service` (or `DISTINCT ON (service)` for 1) |
| `top 10 host` / `rare 10 host` | `SELECT host, count(*) AS n FROM main GROUP BY host ORDER BY n DESC\|ASC LIMIT 10` |
| `eval filter(a, x -> ...)` | `array_filter(a, x -> ...)` or `arrayFilter(x -> ..., a)` |
| `eval transform(a, (x, i) -> ...)` | `array_transform(a, (x, i) -> ...)` or `arrayMap((x, i) -> ..., a)` |
| `where exists(a, x -> ...)` | `WHERE array_exists(a, x -> ...)` or `WHERE arrayExists(x -> ..., a)` |
| `where forall(a, x -> ...)` | `WHERE array_all(a, x -> ...)` or `WHERE forall(a, x -> ...)` |
| `eval reduce(a, 0, (acc, x) -> ...)` | `array_reduce(a, 0, (acc, x) -> ...)` |
| `mvexpand tags` / `expand tags` | `FROM main CROSS JOIN UNNEST(tags) AS t(tag)` |
| `fields - _raw` | `SELECT * EXCLUDE (_raw)` |
| `fillnull value=0 col` | `coalesce(col, 0)` or `zeroIfNull(col)` |
| `lookup dim k output v` | `LEFT JOIN dim ON ...` (auto-accelerated for small tables) |
| `spath input=body path=a.b` | `body.a.b`, `body->>'a.b'`, `json_extract_string(body, '$.a.b')` |

:::note Pipe-only commands that remain in PPL
Dynamic pivot and report-reshaping commands whose output schema depends on data
values—such as `transpose`, `addtotals` / `addcoltotals`, `appendcol`,
wildcard `fillnull` across unknown columns, and auto-pivoting `chart` /
`timechart` series columns—are intentionally kept in
[OpenSearch PPL](../ppl/overview.md). In SQL, use long-format `GROUP BY`,
conditional `countIf(...)` columns, or `UNION ALL` for summary rows.
:::
